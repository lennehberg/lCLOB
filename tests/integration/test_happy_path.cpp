// Happy-path integration tests (assignment section 1): a Book over the fake connector, driven
// through its public API exactly as the CLI drives it, with the real worker threads. Expected
// books are literals or the independent ReferenceBook/ExchangeSimulator model.
#include "BookTestAccess.h"
#include "FakeConnector.h"
#include "ReferenceBook.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <string>
#include <vector>

using namespace clobtest;

TEST_SUITE("integration") {

// What: the complete life of one symbol: add (subscribe, then snapshot), live updates, print,
// list, remove, with every connector resource released at the end.
// How: snapshot 1000 for BTCUSDT; add -> OK, the snapshot was requested only after the
// subscription was confirmed, and the book equals the snapshot; events 1001 and [1002,1003]
// change both sides; the book, the parsed printout and the watchlist are checked exactly;
// remove -> OK and the fake has no connection, subscription or unscripted request left.
TEST_CASE("Happy path - add sync update print list and remove a symbol") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    fake.queueSnapshot("BTCUSDT", makeSnapshot(1000, {{"30000.00000000", "1.50000000"}, {"29999.50000000", "2.00000000"}},
                                               {{"30000.50000000", "1.00000000"}, {"30001.00000000", "3.00000000"}}));
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    REQUIRE(fake.logIndex("waitSubscribed#1:5000ms") >= 0);
    CHECK(fake.logIndex("waitSubscribed#1:5000ms") < fake.logIndex("snapshot:BTCUSDT"));
    CHECK(BookTestAccess::workerStarted(book, "BTCUSDT"));
    CHECK(BookTestAccess::state(book, "BTCUSDT") ==
          BookState{{{"30000", "1.5"}, {"29999.5", "2"}}, {{"30000.5", "1"}, {"30001", "3"}}, 1000});

    REQUIRE(fake.emit("BTCUSDT", makeEvent(1001, 1001, {{"30000.00000000", "0.50000000"}}, {})));
    REQUIRE(fake.emit("BTCUSDT", makeEvent(1002, 1003, {}, {{"30000.50000000", "0.00000000"},
                                                             {"30000.25000000", "2.00000000"}})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "BTCUSDT", 1003));
    const BookState expected{{{"30000", "0.5"}, {"29999.5", "2"}}, {{"30000.25", "2"}, {"30001", "3"}}, 1003};
    CHECK(BookTestAccess::state(book, "BTCUSDT") == expected);

    book.printSymbolTree("BTCUSDT");
    const auto printed = parsePrintedBooks(out.str());
    REQUIRE(printed.size() == 1);
    CHECK(printed[0].symbol == "BTCUSDT");
    CHECK(printed[0].lastUpdateID == expected.lastUpdateID);
    CHECK(printed[0].bids == expected.bids);
    CHECK(printed[0].asks == expected.asks);

    out.clear();
    book.printSymbols();
    CHECK(out.str() == "BTCUSDT\n\n");

    CHECK(book.removeSymbol("BTCUSDT") == OK);
    CHECK_FALSE(BookTestAccess::contains(book, "BTCUSDT"));
    CHECK(fake.openConnections() == 0);
    CHECK(fake.liveSubscriptions() == 0);
    CHECK(fake.unscriptedSnapshotRequests() == 0);
}

// What: a long realistic stream keeps the book identical to the independent reference model.
// How: sync from an ExchangeSimulator snapshot, emit 2000 simulated events, wait for the last ID,
// compare the whole book with the simulator's ReferenceBook.
TEST_CASE("Happy path - simulated stream keeps the book equal to the reference") {
    FakeConnector fake;
    ExchangeSimulator exchange("BTCUSDT", 21);
    Book book(fake);
    fake.queueSnapshot("BTCUSDT", exchange.snapshot());
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    for (int i = 0; i < 2000; ++i) REQUIRE(fake.emit("BTCUSDT", exchange.next()));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "BTCUSDT", exchange.lastUpdateId()));
    CHECK(BookTestAccess::state(book, "BTCUSDT") == exchange.book().state());
    CHECK(fake.snapshotRequests("BTCUSDT") == 1);
}

// What: two watched symbols are independent: each has its own connection, worker and book, and
// events of one never change the other.
// How: two simulators (different seeds and IDs); interleave 500 events each; both books equal
// their references; then 200 more events for BTCUSDT only leave ETHUSDT's book unchanged.
TEST_CASE("Happy path - two symbols are tracked independently") {
    FakeConnector fake;
    ExchangeSimulator btc("BTCUSDT", 1);
    ExchangeSimulator eth("ETHUSDT", 2, 5'000'000);
    Book book(fake);
    fake.queueSnapshot("BTCUSDT", btc.snapshot());
    fake.queueSnapshot("ETHUSDT", eth.snapshot());
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    REQUIRE(book.addSymbol("ETHUSDT") == OK);
    CHECK(fake.liveSubscriptions("BTCUSDT") == 1);
    CHECK(fake.liveSubscriptions("ETHUSDT") == 1);
    for (int i = 0; i < 500; ++i) {
        REQUIRE(fake.emit("BTCUSDT", btc.next()));
        REQUIRE(fake.emit("ETHUSDT", eth.next()));
    }
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "BTCUSDT", btc.lastUpdateId()));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "ETHUSDT", eth.lastUpdateId()));
    CHECK(BookTestAccess::state(book, "BTCUSDT") == btc.book().state());
    CHECK(BookTestAccess::state(book, "ETHUSDT") == eth.book().state());

    const auto ethBefore = BookTestAccess::state(book, "ETHUSDT");
    for (int i = 0; i < 200; ++i) REQUIRE(fake.emit("BTCUSDT", btc.next()));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "BTCUSDT", btc.lastUpdateId()));
    CHECK(BookTestAccess::state(book, "BTCUSDT") == btc.book().state());
    CHECK(BookTestAccess::state(book, "ETHUSDT") == ethBefore);
}

// What: events that arrive between the subscription and the snapshot are handled by the Binance
// procedure: those with u <= the snapshot ID are dropped, the one straddling it is applied, later
// ones are applied, and no resync is needed.
// How: from the fake's onSubscribed hook (before the snapshot request) emit [990,995] (bid 50/9),
// [996,1000] (ask 150/8), [999,1002] (bid 100/2) and [1003,1003] (bid 101/1); snapshot 1000 has
// bid 100/1 and ask 102/1. The two old events touch levels nothing later overwrites, so applying
// either would leave bid 50 or ask 150 in the book. Expected: bids 101/1 and 100/2, ask 102/1,
// ID 1003, one snapshot request.
TEST_CASE("Happy path - events buffered before the snapshot follow the Binance procedure") {
    FakeConnector fake;
    Book book(fake);
    int delivered = 0;
    fake.onSubscribed("BTCUSDT", [&] {
        delivered += fake.emit("BTCUSDT", makeEvent(990, 995, {{"50", "9"}}, {}));
        delivered += fake.emit("BTCUSDT", makeEvent(996, 1000, {}, {{"150", "8"}}));
        delivered += fake.emit("BTCUSDT", makeEvent(999, 1002, {{"100", "2"}}, {}));
        delivered += fake.emit("BTCUSDT", makeEvent(1003, 1003, {{"101", "1"}}, {}));
    });
    fake.queueSnapshot("BTCUSDT", makeSnapshot(1000, {{"100", "1"}}, {{"102", "1"}}));
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    CHECK(delivered == 4);
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "BTCUSDT", 1003));
    CHECK(BookTestAccess::state(book, "BTCUSDT") == BookState{{{"101", "1"}, {"100", "2"}}, {{"102", "1"}}, 1003});
    CHECK(fake.snapshotRequests("BTCUSDT") == 1);
}

// What: payloads written as Binance sends them (JSON, decoded with the connector's own models)
// flow through to the book.
// How: snapshot 156 for BNBBTC, then the depthUpdate example from the Binance documentation
// (U 157, u 160) and a follow-up event, both as JSON text; compare the exact book.
TEST_CASE("Happy path - Binance JSON payloads are decoded and applied") {
    FakeConnector fake;
    Book book(fake);
    fake.queueSnapshot("BNBBTC", snapshotFromJson(R"({"lastUpdateId":156,
        "bids":[["0.0024","5"],["0.0023","1"]],"asks":[["0.0026","50"]]})"));
    REQUIRE(book.addSymbol("BNBBTC") == OK);
    REQUIRE(fake.emitJson("BNBBTC", R"({"e":"depthUpdate","E":1672515782136,"s":"BNBBTC","U":157,"u":160,
        "b":[["0.0024","10"]],"a":[["0.0026","100"]]})"));
    REQUIRE(fake.emitJson("BNBBTC", R"({"e":"depthUpdate","E":1672515782137,"s":"BNBBTC","U":161,"u":161,
        "b":[["0.0023","0"]],"a":[["0.0027","1.5"]]})"));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "BNBBTC", 161));
    CHECK(BookTestAccess::state(book, "BNBBTC") ==
          BookState{{{"0.0024", "10"}}, {{"0.0026", "100"}, {"0.0027", "1.5"}}, 161});
}

}
