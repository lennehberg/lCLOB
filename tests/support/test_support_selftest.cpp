// Self-tests of the test infrastructure (fake connector, builders, reference model). If these
// fail, the failures of other test executables say nothing about the production code.
#include "BookTestAccess.h"
#include "FakeConnector.h"
#include "FakeDefaultConnector.h"
#include "ReferenceBook.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <atomic>
#include <latch>
#include <thread>

using namespace clobtest;

TEST_SUITE("support") {

// What: the reference model writes numbers exactly as binance::common::Decimal canonicalizes
// them; the expected results of the stress/E2E tests rely on this agreement.
// How: format a set of fixed-point values both ways and compare.
TEST_CASE("Support - reference canonical form matches Decimal") {
    struct Case { std::int64_t units; int decimals; };
    const Case cases[] = {{1230, 2}, {10000, 2}, {50, 2}, {1, 8}, {150000000, 8}, {0, 8},
                          {100000000, 8}, {123456789, 8}, {-150, 2}, {7, 0}};
    for (const auto& c : cases) {
        const auto raw = ReferenceBook::binanceStyle(c.units, c.decimals);
        CAPTURE(raw);
        CHECK(binance::common::Decimal(raw).str() == ReferenceBook::canonical(c.units, c.decimals));
    }
    CHECK(ReferenceBook::binanceStyle(1230, 2) == "12.30000000");
    CHECK(ReferenceBook::canonical(1230, 2) == "12.3");
    CHECK(ReferenceBook::canonical(10000, 2) == "100");
    CHECK(ReferenceBook::canonical(50, 2) == "0.5");
}

// What: the JSON builders decode Binance payloads with the connector's own decoders.
// How: decode the depthUpdate and depth-snapshot examples from the Binance documentation and
// check every field.
TEST_CASE("Support - Binance JSON payloads decode with the connector models") {
    const auto event = eventFromJson(R"({"e":"depthUpdate","E":1672515782136,"s":"BNBBTC",
        "U":157,"u":160,"b":[["0.0024","10"]],"a":[["0.0026","100"]]})");
    REQUIRE(event.u_uppercase.has_value());
    REQUIRE(event.u.has_value());
    CHECK(*event.u_uppercase == 157);
    CHECK(*event.u == 160);
    CHECK(event.s == std::optional<std::string>("BNBBTC"));
    CHECK(event.b == std::optional<Levels>(Levels{{"0.0024", "10"}}));
    CHECK(event.a == std::optional<Levels>(Levels{{"0.0026", "100"}}));

    const auto missing = eventFromJson(R"({"e":"depthUpdate","u":160,"b":[],"a":[]})");
    CHECK_FALSE(missing.u_uppercase.has_value());

    const auto snapshot = snapshotFromJson(R"({"lastUpdateId":1027024,
        "bids":[["4.00000000","431.00000000"]],"asks":[["4.00000200","12.00000000"]]})");
    CHECK(snapshot.last_update_id == std::optional<std::int64_t>(1027024));
    CHECK(snapshot.bids == std::optional<Levels>(Levels{{"4.00000000", "431.00000000"}}));
    CHECK(snapshot.asks == std::optional<Levels>(Levels{{"4.00000200", "12.00000000"}}));
}

// What: the fake mirrors the connector contract SymbolStream relies on.
// How: drive a fake connection by hand: payloads before onMessage are buffered and then
// delivered in order, deliveries stop after unsubscribe(), and every call is recorded.
TEST_CASE("Support - fake connection buffers, delivers and stops after unsubscribe") {
    FakeConnector fake;
    std::vector<std::int64_t> received;
    {
        auto connection = fake.connect();
        connection->subscribeDiffDepth("BTCUSDT");
        CHECK(fake.emit("BTCUSDT", makeEvent(1, 1)));   // before onMessage: buffered
        CHECK(fake.emit("BTCUSDT", makeEvent(2, 2)));
        connection->onMessage([&](const DepthEvent& e) { received.push_back(*e.u); });
        CHECK(received == std::vector<std::int64_t>{1, 2});
        connection->waitSubscribed(std::chrono::seconds{5});
        CHECK(fake.emit("BTCUSDT", makeEvent(3, 3)));
        CHECK(received == std::vector<std::int64_t>{1, 2, 3});
        connection->unsubscribe();
        CHECK_FALSE(fake.emit("BTCUSDT", makeEvent(4, 4)));
        CHECK(received == std::vector<std::int64_t>{1, 2, 3});
        connection->disconnect();
        CHECK(fake.openConnections() == 1);
    }
    CHECK(fake.openConnections() == 0);
    const auto record = fake.newestConnection("BTCUSDT");
    REQUIRE(record.has_value());
    CHECK(record->delivered == 3);
    CHECK(record->dropped == 1);
    CHECK(record->waitSubscribedTimeout == std::chrono::milliseconds{5000});
    CHECK(record->unsubscribeCalls == 1);
    CHECK(record->disconnectCalls == 1);
    CHECK(record->destroyed);
    CHECK(fake.log() == std::vector<std::string>{"connect#1", "subscribe#1:BTCUSDT", "onMessage#1",
                                                 "waitSubscribed#1:5000ms", "unsubscribe#1",
                                                 "disconnect#1", "destroy#1"});
}

// What: unsubscribe() waits for a message callback that is running, like the connector's
// WebsocketStreamHandle::unsubscribe(), and may be called again (SymbolStream::stop() can run
// twice: from a failed worker and from the destructor).
// How: block a callback on a latch, call unsubscribe() on another thread, check that it stays
// blocked until the callback is released, then unsubscribe again.
TEST_CASE("Support - fake unsubscribe waits for a running callback") {
    FakeConnector fake;
    auto connection = fake.connect();
    connection->subscribeDiffDepth("ETHUSDT");
    std::atomic<bool> inCallback{false};
    std::latch release(1);
    connection->onMessage([&](const DepthEvent&) {
        inCallback = true;
        release.wait();
    });
    std::thread io([&] { fake.emit("ETHUSDT", makeEvent(1, 1, {}, {}, "ETHUSDT")); });
    if (!waitUntil([&] { return inCallback.load(); })) {
        release.count_down();
        io.join();
        FAIL("the message callback was never called");
    }
    std::atomic<bool> unsubscribed{false};
    std::thread control([&] {
        connection->unsubscribe();
        unsubscribed = true;
    });
    CHECK(staysFalseFor([&] { return unsubscribed.load(); }, std::chrono::milliseconds{50}));
    release.count_down();
    io.join();
    control.join();
    CHECK(unsubscribed);
    connection->unsubscribe();
    connection->disconnect();
    connection->disconnect();
    const auto record = fake.newestConnection("ETHUSDT");
    REQUIRE(record.has_value());
    CHECK(record->unsubscribeCalls == 2);
    CHECK(record->disconnectCalls == 2);
    CHECK(record->delivered == 1);
    CHECK_FALSE(fake.emit("ETHUSDT", makeEvent(2, 2, {}, {}, "ETHUSDT")));
}

// What: the fake records the depth limit it is given (the last value counts), logs each call,
// and reset() forgets it.
// How: a new fake has none; set 5000, then 100; check depthLimit() and the log; reset; none again.
TEST_CASE("Support - fake records the depth limit until reset") {
    FakeConnector fake;
    CHECK_FALSE(fake.depthLimit().has_value());
    fake.setDepthLimit(5000);
    fake.setDepthLimit(100);
    REQUIRE(fake.depthLimit().has_value());
    CHECK(*fake.depthLimit() == 100);
    CHECK(fake.log() == std::vector<std::string>{"depthLimit:5000", "depthLimit:100"});
    fake.reset();
    CHECK_FALSE(fake.depthLimit().has_value());
    CHECK(fake.log().empty());
}

// What: scripted REST answers are served in order and failures are thrown as connector errors.
// How: queue a snapshot, an error and a handler, request three times; a fourth unscripted
// request throws NetworkError and is counted.
TEST_CASE("Support - fake snapshot script order and errors") {
    FakeConnector fake;
    fake.queueSnapshot("BTCUSDT", makeSnapshot(10));
    fake.queueSnapshotError("BTCUSDT", unknownSymbolError());
    fake.queueSnapshotHandler("BTCUSDT", [](const std::string&) { return makeSnapshot(30); });
    CHECK(fake.getDepthSnapshot("BTCUSDT").last_update_id == std::optional<std::int64_t>(10));
    try {
        fake.getDepthSnapshot("BTCUSDT");
        FAIL("expected BadRequestError");
    } catch (const binance::common::BadRequestError& e) {
        CHECK(e.code() == std::optional<std::int64_t>(-1121));
    }
    CHECK(fake.getDepthSnapshot("BTCUSDT").last_update_id == std::optional<std::int64_t>(30));
    CHECK_THROWS_AS(fake.getDepthSnapshot("BTCUSDT"), binance::common::NetworkError);
    CHECK(fake.unscriptedSnapshotRequests() == 1);
    CHECK(fake.snapshotRequests("BTCUSDT") == 4);
}

// What: a closed snapshot gate blocks the request until it is opened.
// How: request on a helper thread, wait until the fake has counted it, check it is still
// blocked, open the gate and check it completes.
TEST_CASE("Support - fake snapshot gate blocks until opened") {
    FakeConnector fake;
    fake.queueSnapshot("BTCUSDT", makeSnapshot(42));
    fake.closeSnapshotGate("BTCUSDT");
    std::atomic<bool> done{false};
    std::thread requester([&] {
        (void)fake.getDepthSnapshot("BTCUSDT");
        done = true;
    });
    CHECK(fake.waitForSnapshotRequests("BTCUSDT", 1, std::chrono::seconds{5}));
    CHECK(staysFalseFor([&] { return done.load(); }, std::chrono::milliseconds{50}));
    fake.openSnapshotGate("BTCUSDT");
    requester.join();
    CHECK(done);
}

// What: the whole harness works with the real Book: add, sync, apply events, read state, remove.
// How: snapshot at 100, two consecutive events, then wait (bounded) until the worker reaches
// u = 102 and compare the exact book; removing releases the fake connection.
TEST_CASE("Support - Book end to end through the fake connector") {
    FakeConnector fake;
    {
        Book book(fake);
        fake.queueSnapshot("BTCUSDT", makeSnapshot(100, {{"100.00", "1.0"}}, {{"101.00", "2.0"}}));
        REQUIRE(book.addSymbol("BTCUSDT") == OK);
        CHECK(BookTestAccess::state(book, "BTCUSDT") ==
              BookState{{{"100", "1"}}, {{"101", "2"}}, 100});

        CHECK(fake.emit("BTCUSDT", makeEvent(101, 101, {{"100.00", "3.5"}}, {})));
        CHECK(fake.emit("BTCUSDT", makeEvent(102, 102, {{"99.50", "1"}}, {{"101.00", "0"}})));
        REQUIRE(BookTestAccess::waitForLastUpdateID(book, "BTCUSDT", 102));
        CHECK(BookTestAccess::state(book, "BTCUSDT") ==
              BookState{{{"100", "3.5"}, {"99.5", "1"}}, {}, 102});

        CHECK(book.removeSymbol("BTCUSDT") == OK);
        CHECK(fake.openConnections() == 0);
        CHECK(fake.liveSubscriptions() == 0);
    }
    CHECK(fake.unscriptedSnapshotRequests() == 0);
}

// What: the simulator and its reference book agree with the production book.
// How: sync a Book from the simulator's snapshot, stream 500 simulated events, and compare the
// final book with the simulator's reference state.
TEST_CASE("Support - exchange simulator drives Book to the reference state") {
    FakeConnector fake;
    ExchangeSimulator exchange("BTCUSDT", 7);
    Book book(fake);
    fake.queueSnapshot("BTCUSDT", exchange.snapshot());
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    for (int i = 0; i < 500; ++i) REQUIRE(fake.emit("BTCUSDT", exchange.next()));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "BTCUSDT", exchange.lastUpdateId()));
    CHECK(BookTestAccess::state(book, "BTCUSDT") == exchange.book().state());
}

// What: CoutCapture and parsePrintedBooks read Book's print format.
// How: print a known book and parse it back.
TEST_CASE("Support - printed book parser") {
    FakeConnector fake;
    CoutCapture capture;
    Book book(fake);
    fake.queueSnapshot("BTCUSDT", makeSnapshot(7, {{"10", "1"}, {"11", "2"}}, {{"12", "3"}}));
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    book.printSymbolTree("BTCUSDT");
    const auto books = parsePrintedBooks(capture.str());
    REQUIRE(books.size() == 1);
    CHECK(books[0].symbol == "BTCUSDT");
    CHECK(books[0].lastUpdateID == 7);
    CHECK(books[0].bids == LevelList{{"11", "2"}, {"10", "1"}});
    CHECK(books[0].asks == LevelList{{"12", "3"}});
}

// What: offline executables resolve defaultConnector() to the process-wide fake.
// How: a default-constructed Book adds a symbol through defaultFakeConnector().
TEST_CASE("Support - default connector is the fake in offline tests") {
    auto& fake = defaultFakeConnector();
    fake.reset();
    {
        Book book;
        fake.queueSnapshot("BTCUSDT", makeSnapshot(1));
        CHECK(book.addSymbol("BTCUSDT") == OK);
        CHECK(fake.connectCalls() == 1);
    }
    CHECK(fake.openConnections() == 0);
}

}
