// Symbol management and network errors (assignment section 2): the Status returned by
// Book::addSymbol / removeSymbol for every connector failure the fake can produce, and the
// guarantee that a failed or duplicate add leaves nothing behind (no symbol, worker,
// subscription or connection). Also: remove/re-add, retry after a failure, and unexpected
// disconnections. binance-connector-cpp reconnects and resubscribes dropped connections by
// itself, so a disconnection reaches the book as a pause in events followed by an update-ID gap,
// and possibly a few repeated events.
#include "BookTestAccess.h"
#include "FakeConnector.h"
#include "ReferenceBook.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <exception>
#include <functional>
#include <stdexcept>
#include <string>
#include <vector>

using namespace clobtest;

namespace {

const std::string kSym = "BTCUSDT";

// Checks that a failed add left nothing behind.
void expectNothingLeft(FakeConnector& fake, Book& book, const std::string& symbol) {
    CHECK_FALSE(BookTestAccess::contains(book, symbol));
    CHECK(BookTestAccess::size(book) == 0);
    CHECK(fake.openConnections() == 0);
    CHECK(fake.liveSubscriptions() == 0);
}

// Adds kSym from snapshot 100 (bid 100/1, ask 101/1).
void addSynced(FakeConnector& fake, Book& book, const std::string& symbol = kSym) {
    fake.queueSnapshot(symbol, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(book.addSymbol(symbol) == OK);
}

}

TEST_SUITE("integration") {

// What: errors of the REST snapshot request map to add statuses: -1121 "Invalid symbol." is
// UNKNOWN_SYMBOL; every other REST error is ADD_FAILED -- including a request timeout, which is
// reported as ADD_FAILED and not CONNECTION_TIMEOUT (characterizes the current design).
// How: for each error, a fresh Book whose snapshot request throws it; check the Status, that
// the WebSocket was connected and the snapshot requested once, and that nothing is left.
TEST_CASE("Symbol management - snapshot request errors map to add statuses") {
    struct Case {
        const char* what;
        std::exception_ptr error;
        int expected;
    };
    const std::vector<Case> cases{
        {"-1121 invalid symbol", unknownSymbolError(), UNKNOWN_SYMBOL},
        {"-1100 illegal characters (lowercase symbol)",
         badRequestError(-1100, "Illegal characters found in parameter 'symbol'; legal range is '^[A-Z0-9-_.]{1,20}$'."),
         ADD_FAILED},
        {"network error", restNetworkError(), ADD_FAILED},
        {"request timeout", restTimeoutError(), ADD_FAILED},
        {"HTTP 503", restServerError(), ADD_FAILED},
        {"HTTP 429", restRateLimitError(), ADD_FAILED},
    };
    for (const auto& c : cases) {
        CAPTURE(c.what);
        FakeConnector fake;
        Book book(fake);
        fake.queueSnapshotError(kSym, c.error);
        CHECK(book.addSymbol(kSym) == c.expected);
        CHECK(fake.connectCalls() == 1);
        CHECK(fake.snapshotRequests(kSym) == 1);
        expectNothingLeft(fake, book, kSym);
    }
}

// What: WebSocket errors map to add statuses: any timeout (connect or subscription
// confirmation) is CONNECTION_TIMEOUT, every other WebSocket error is CONNECTION_FAILED; no
// snapshot is requested and nothing is left.
// How: for each failure point and error, a fresh Book; check the Status, zero snapshot requests,
// and no symbol, connection or subscription left.
TEST_CASE("Symbol management - WebSocket errors map to add statuses") {
    struct Case {
        const char* what;
        std::function<void(FakeConnector&)> script;
        int expected;
    };
    const std::vector<Case> cases{
        {"connect: network error", [](FakeConnector& f) { f.failNextConnect(wsNetworkError()); }, CONNECTION_FAILED},
        {"connect: handshake 403", [](FakeConnector& f) { f.failNextConnect(wsHandshakeError()); }, CONNECTION_FAILED},
        {"connect: timeout", [](FakeConnector& f) { f.failNextConnect(wsTimeoutError()); }, CONNECTION_TIMEOUT},
        {"subscribe: network error", [](FakeConnector& f) { f.failNextSubscribe(kSym, wsNetworkError()); }, CONNECTION_FAILED},
        {"waitSubscribed: timeout", [](FakeConnector& f) { f.failNextWaitSubscribed(kSym, wsTimeoutError()); }, CONNECTION_TIMEOUT},
        {"waitSubscribed: rejected", [](FakeConnector& f) { f.failNextWaitSubscribed(kSym, wsSubscriptionRejectedError()); }, CONNECTION_FAILED},
        {"waitSubscribed: cancelled", [](FakeConnector& f) { f.failNextWaitSubscribed(kSym, wsCancelledError()); }, CONNECTION_FAILED},
    };
    for (const auto& c : cases) {
        CAPTURE(c.what);
        FakeConnector fake;
        Book book(fake);
        c.script(fake);
        CHECK(book.addSymbol(kSym) == c.expected);
        CHECK(fake.snapshotRequests(kSym) == 0);
        expectNothingLeft(fake, book, kSym);
    }
}

// What: an exception that is not a connector error while the connection is being set up (e.g.
// std::bad_alloc, or an error the connector does not wrap) is reported as ADD_FAILED, and nothing
// is left. (No symbol was inserted yet, so addSymbol's catch-all handler has nothing to erase.)
// How: the next connect throws std::runtime_error; addSymbol returns ADD_FAILED, no snapshot was
// requested, and no symbol, connection or subscription is left.
TEST_CASE("Symbol management - other exceptions while connecting report add failed") {
    FakeConnector fake;
    Book book(fake);
    fake.failNextConnect(std::make_exception_ptr(std::runtime_error("unexpected")));
    CHECK(book.addSymbol(kSym) == ADD_FAILED);
    CHECK(fake.connectCalls() == 1);
    CHECK(fake.snapshotRequests(kSym) == 0);
    expectNothingLeft(fake, book, kSym);
}

// What: a failed add does not show up anywhere and does not disturb symbols already watched.
// How: ETHUSDT is watched; adding BTCUSDT fails (-1121); the watchlist prints only ETHUSDT and
// ETHUSDT keeps applying events.
TEST_CASE("Symbol management - failed add leaves no trace in the watchlist") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book, "ETHUSDT");
    fake.queueSnapshotError(kSym, unknownSymbolError());
    CHECK(book.addSymbol(kSym) == UNKNOWN_SYMBOL);
    book.printSymbols();
    CHECK(out.str() == "ETHUSDT\n\n");
    CHECK(fake.openConnections() == 1);
    REQUIRE(fake.emit("ETHUSDT", makeEvent(101, 101, {{"100", "2"}}, {}, "ETHUSDT")));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "ETHUSDT", 101));
}

// What: adding a symbol that is already watched returns DUPLICATE and creates nothing (no
// connection, no subscription, no snapshot request); the original keeps updating.
// How: add, then add again; the fake's call log does not grow; an event is still applied.
TEST_CASE("Symbol management - duplicate add creates nothing and keeps the original running") {
    FakeConnector fake;
    Book book(fake);
    addSynced(fake, book);
    const auto logSize = fake.log().size();
    CHECK(book.addSymbol(kSym) == DUPLICATE);
    CHECK(fake.log().size() == logSize);
    CHECK(fake.connectCalls() == 1);
    CHECK(fake.snapshotRequests(kSym) == 1);
    CHECK(fake.openConnections() == 1);
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"100", "2"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 101));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "2"}}, {{"101", "1"}}, 101});
}

// What: removing a symbol that is not watched returns NOT_FOUND; removing twice returns OK then
// NOT_FOUND.
// How: remove an unknown symbol; add, remove, remove again.
TEST_CASE("Symbol management - removing an unknown or already removed symbol is NOT_FOUND") {
    FakeConnector fake;
    Book book(fake);
    CHECK(book.removeSymbol("XRPUSDT") == NOT_FOUND);
    addSynced(fake, book);
    CHECK(book.removeSymbol(kSym) == OK);
    CHECK(book.removeSymbol(kSym) == NOT_FOUND);
    CHECK(fake.openConnections() == 0);
}

// What: a symbol added again after removal starts over: a new connection and only the new
// snapshot's state, nothing kept from before.
// How: add (snapshot 100), apply event 101, remove; add again with snapshot 500; the newest
// connection is #2, #1 is destroyed, and the book equals snapshot 500.
TEST_CASE("Symbol management - re-add after remove starts from a fresh snapshot") {
    FakeConnector fake;
    Book book(fake);
    addSynced(fake, book);
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"99", "1"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 101));
    REQUIRE(book.removeSymbol(kSym) == OK);

    fake.queueSnapshot(kSym, makeSnapshot(500, {{"90", "1"}}, {{"110", "1"}}));
    CHECK(book.addSymbol(kSym) == OK);
    CHECK(fake.newestConnection(kSym)->id == 2);
    CHECK(fake.connections().front().destroyed);
    CHECK(fake.openConnections() == 1);
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"90", "1"}}, {{"110", "1"}}, 500});
}

// What: an add that failed can simply be retried, and the retry ends with exactly one live
// connection.
// How: first a REST timeout then success; separately a WebSocket connect failure then success.
TEST_CASE("Symbol management - retry after a failed add succeeds") {
    SUBCASE("after a snapshot failure") {
        FakeConnector fake;
        Book book(fake);
        fake.queueSnapshotError(kSym, restTimeoutError());
        fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {}));
        CHECK(book.addSymbol(kSym) == ADD_FAILED);
        CHECK(book.addSymbol(kSym) == OK);
        CHECK(fake.connectCalls() == 2);
        CHECK(fake.openConnections() == 1);
        CHECK(fake.liveSubscriptions(kSym) == 1);
        CHECK(BookTestAccess::lastUpdateID(book, kSym) == 100);
    }
    SUBCASE("after a connection failure") {
        FakeConnector fake;
        Book book(fake);
        fake.failNextConnect(wsNetworkError());
        fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {}));
        CHECK(book.addSymbol(kSym) == CONNECTION_FAILED);
        CHECK(book.addSymbol(kSym) == OK);
        CHECK(fake.openConnections() == 1);
        CHECK(fake.liveSubscriptions(kSym) == 1);
    }
}

// What: when the feed stalls (connection lost, connector not yet reconnected), the book keeps
// serving its last state with no indication that it is stale: no resync, no termination, a
// normal printout. Characterizes a design gap: there is no staleness detection.
// How: sync, apply event 101, then send nothing; within a short window nothing happens (no
// snapshot request, not terminated) and the print shows the 101 book.
TEST_CASE("Symbol management - stalled feed keeps serving the last book (design gap)") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"100", "2"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 101));
    CHECK(staysFalseFor([&] { return fake.snapshotRequests(kSym) > 1 || BookTestAccess::terminated(book, kSym); },
                        std::chrono::milliseconds{100}));
    book.printSymbolTree(kSym);
    const auto printed = parsePrintedBooks(out.str());
    REQUIRE(printed.size() == 1);
    CHECK(printed[0].lastUpdateID == 101);
    CHECK(printed[0].bids == LevelList{{"100", "2"}});
}

// What: when the feed resumes after a reconnect, the events missed during the outage show up as
// an update-ID gap; the book resyncs from one new snapshot and then follows the stream again.
// How: simulator stream; apply 100 events; advance the exchange 25 events without sending them
// (the outage); script the recovery snapshot as the exchange's state at that point; send 100
// more events. The book equals the reference, with exactly two snapshot requests.
TEST_CASE("Symbol management - feed resuming after a gap resyncs from a new snapshot") {
    FakeConnector fake;
    ExchangeSimulator exchange(kSym, 33);
    Book book(fake);
    fake.queueSnapshot(kSym, exchange.snapshot());
    REQUIRE(book.addSymbol(kSym) == OK);
    for (int i = 0; i < 100; ++i) REQUIRE(fake.emit(kSym, exchange.next()));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, exchange.lastUpdateId()));

    for (int i = 0; i < 25; ++i) (void)exchange.next();     // lost while disconnected
    fake.queueSnapshot(kSym, exchange.snapshot());
    for (int i = 0; i < 100; ++i) REQUIRE(fake.emit(kSym, exchange.next()));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, exchange.lastUpdateId()));
    CHECK(BookTestAccess::state(book, kSym) == exchange.book().state());
    CHECK(fake.snapshotRequests(kSym) == 2);
    CHECK_FALSE(BookTestAccess::terminated(book, kSym));
}

// What: events delivered again around a reconnect or connection renewal -- older than the book --
// are ignored: they change nothing and cause no resync.
// How: apply 101 (bid 100 -> 5), 102 (bid 100 -> 2, bid 50 -> 9) and 103 (bid 100 -> 3, bid 50
// removed, ask 101 -> 4); deliver 101 and 102 again, then 104 (ask 102 -> 1) as a sentinel. Had
// the repeats been applied, bid 100 would be 2 and bid 50 back at 9. Expected: bids 100/3, asks
// 101/4 and 102/1, ID 104, one snapshot request. (103 is not repeated: replaying a stream up to
// the book's own ID, in order, rebuilds the same book and would hide a re-application.)
TEST_CASE("Symbol management - repeated events after a reconnect are ignored") {
    FakeConnector fake;
    Book book(fake);
    addSynced(fake, book);
    const auto e101 = makeEvent(101, 101, {{"100", "5"}}, {});
    const auto e102 = makeEvent(102, 102, {{"100", "2"}, {"50", "9"}}, {});
    REQUIRE(fake.emit(kSym, e101));
    REQUIRE(fake.emit(kSym, e102));
    REQUIRE(fake.emit(kSym, makeEvent(103, 103, {{"100", "3"}, {"50", "0"}}, {{"101", "4"}})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 103));
    REQUIRE(fake.emit(kSym, e101));
    REQUIRE(fake.emit(kSym, e102));
    REQUIRE(fake.emit(kSym, makeEvent(104, 104, {}, {{"102", "1"}})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 104));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "3"}}, {{"101", "4"}, {"102", "1"}}, 104});
    CHECK(fake.snapshotRequests(kSym) == 1);
}

// What: re-adding a terminated symbol replaces it (OK, not DUPLICATE); if that re-add fails --
// at the snapshot, the connection, the subscription or its confirmation (the last three fail
// while constructing the new entry, a different path from a snapshot failure) -- the terminated
// entry is gone too, the Status reports the failure, and nothing is left open or subscribed.
// How: terminate the worker with a malformed event; script one failure (each in its own
// subcase); addSymbol returns that failure's Status; nothing is left.
TEST_CASE("Symbol management - failed re-add of a terminated symbol removes it") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"100"}}, {})));
    REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
    REQUIRE(out.waitFor("try adding back symbol.\n"));

    int expected = OK;
    SUBCASE("snapshot: unknown symbol") {
        fake.queueSnapshotError(kSym, unknownSymbolError());
        expected = UNKNOWN_SYMBOL;
    }
    SUBCASE("connect: network error") {
        fake.failNextConnect(wsNetworkError());
        expected = CONNECTION_FAILED;
    }
    SUBCASE("subscribe: network error") {
        fake.failNextSubscribe(kSym, wsNetworkError());
        expected = CONNECTION_FAILED;
    }
    SUBCASE("waitSubscribed: timeout") {
        fake.failNextWaitSubscribed(kSym, wsTimeoutError());
        expected = CONNECTION_TIMEOUT;
    }
    CHECK(book.addSymbol(kSym) == expected);
    expectNothingLeft(fake, book, kSym);
}

// What: a failed add is cleaned up even when the cleanup's disconnect() also throws: the error
// stays inside SymbolStream::stop() (noexcept; an escape would terminate the program), the add
// reports its own failure, and the connection is still released.
// How: the snapshot request fails (network error) and the following disconnect fails too;
// addSymbol returns ADD_FAILED, nothing is left, and the connection was unsubscribed, disconnected
// (failing) and destroyed.
TEST_CASE("Symbol management - failed add is cleaned up even if disconnect fails") {
    FakeConnector fake;
    Book book(fake);
    fake.queueSnapshotError(kSym, restNetworkError());
    fake.failNextDisconnect(kSym, wsNetworkError());
    CHECK(book.addSymbol(kSym) == ADD_FAILED);
    expectNothingLeft(fake, book, kSym);
    const auto record = fake.newestConnection(kSym);
    REQUIRE(record.has_value());
    CHECK(record->unsubscribeCalls == 1);
    CHECK(record->disconnectCalls == 1);
    CHECK(record->destroyed);
    CHECK(fake.logIndex("disconnect-failed#1") >= 0);
}

// What: removing one of several symbols leaves the others connected and updating.
// How: watch BTCUSDT, ETHUSDT and BNBUSDT; remove ETHUSDT; its connection is destroyed and the
// other two still apply events.
TEST_CASE("Symbol management - removing one symbol leaves the others running") {
    FakeConnector fake;
    Book book(fake);
    for (const std::string symbol : {"BTCUSDT", "ETHUSDT", "BNBUSDT"}) addSynced(fake, book, symbol);
    CHECK(book.removeSymbol("ETHUSDT") == OK);
    CHECK(fake.newestConnection("ETHUSDT")->destroyed);
    CHECK(fake.liveSubscriptions() == 2);
    for (const std::string symbol : {"BTCUSDT", "BNBUSDT"}) {
        CAPTURE(symbol);
        REQUIRE(fake.emit(symbol, makeEvent(101, 101, {{"100", "7"}}, {}, symbol)));
        REQUIRE(BookTestAccess::waitForLastUpdateID(book, symbol, 101));
        CHECK(BookTestAccess::state(book, symbol) == BookState{{{"100", "7"}}, {{"101", "1"}}, 101});
    }
    CHECK(BookTestAccess::symbols(book).size() == 2);
}

// What: the symbol is passed to the connector exactly as typed (no upper-casing), so a lowercase
// symbol subscribes as-is and fails at the snapshot with a generic ADD_FAILED (Binance answers
// -1100). Characterizes the current design.
// How: add "btcusdt" with -1100 scripted; the fake saw "subscribe#1:btcusdt" and
// "snapshot:btcusdt"; the Status is ADD_FAILED and nothing is left.
TEST_CASE("Symbol management - symbol text reaches the connector verbatim") {
    FakeConnector fake;
    Book book(fake);
    fake.queueSnapshotError("btcusdt", badRequestError(-1100, "Illegal characters found in parameter 'symbol'."));
    CHECK(book.addSymbol("btcusdt") == ADD_FAILED);
    CHECK(fake.logIndex("subscribe#1:btcusdt") >= 0);
    CHECK(fake.logIndex("snapshot:btcusdt") >= 0);
    expectNothingLeft(fake, book, "btcusdt");
}

}
