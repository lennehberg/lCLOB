// Initialization and recovery (assignment section 8). The implemented policy (Book::updateSymbolTree):
// on an update-ID gap the worker fetches a new snapshot and re-checks the events it kept; after
// three consecutive resync snapshots that do not close the gap, the next gap ends the worker
// ("too many recovery attempts"); the budget resets after any successful update. A failing or
// malformed resync snapshot ends the worker at once. A terminated symbol stays in the watchlist,
// prints "symbol terminated", and can be added again.
#include "BookTestAccess.h"
#include "FakeConnector.h"
#include "ReferenceBook.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <string>

using namespace clobtest;

namespace {

const std::string kSym = "BTCUSDT";
const std::string kFailureSuffix = " try adding back symbol.\n";

void addSynced(FakeConnector& fake, Book& book) {
    fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(book.addSymbol(kSym) == OK);
}

bool waitForStreamStopped(FakeConnector& fake) {
    return waitUntil([&] {
        const auto record = fake.newestConnection(kSym);
        return record && record->unsubscribeCalls >= 1 && record->disconnectCalls >= 1;
    });
}

}

TEST_SUITE("integration") {

// What: if the initial snapshot is older than the first buffered event (U > snapshot + 1), the
// worker fetches a new snapshot before applying anything (Binance procedure).
// How: the onSubscribed hook buffers [105,106] (bid 100/5); snapshot 100 is too old, the resync
// snapshot 104 (bid 100/4) bridges it. Expect ID 106, bid 100/5, two snapshot requests.
TEST_CASE("Recovery - snapshot older than the first buffered event is fetched again") {
    FakeConnector fake;
    Book book(fake);
    fake.onSubscribed(kSym, [&] { fake.emit(kSym, makeEvent(105, 106, {{"100", "5"}}, {})); });
    fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    fake.queueSnapshot(kSym, makeSnapshot(104, {{"100", "4"}}, {{"101", "1"}}));
    REQUIRE(book.addSymbol(kSym) == OK);
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 106));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "5"}}, {{"101", "1"}}, 106});
    CHECK(fake.snapshotRequests(kSym) == 2);
}

// What: a gap after the book is in sync leads to exactly one resync, after which the kept event
// and later events are applied.
// How: sync at 100, apply 101; then [105,105] arrives (102-104 lost); the resync snapshot 104
// (bid 100/4, ask 101/4) bridges it; then [106,106]. Exact final book, two snapshot requests.
TEST_CASE("Recovery - gap after sync resyncs once and continues") {
    FakeConnector fake;
    Book book(fake);
    addSynced(fake, book);
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"100", "2"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 101));
    fake.queueSnapshot(kSym, makeSnapshot(104, {{"100", "4"}}, {{"101", "4"}}));
    REQUIRE(fake.emit(kSym, makeEvent(105, 105, {}, {{"101", "5"}})));
    REQUIRE(fake.emit(kSym, makeEvent(106, 106, {{"99", "6"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 106));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "4"}, {"99", "6"}}, {{"101", "5"}}, 106});
    CHECK(fake.snapshotRequests(kSym) == 2);
    CHECK_FALSE(BookTestAccess::terminated(book, kSym));
}

// What: when the resync snapshot is newer than every event the worker kept, those events are
// dropped as stale and the book is the snapshot; later events apply on top.
// How: sync at 100; the resync snapshot is 110 (bid 100/10); send [103,104] and [105,106] (gap),
// then [111,111]. Expect ID 111 with only the snapshot plus event 111.
TEST_CASE("Recovery - resync snapshot newer than the kept events drops them") {
    FakeConnector fake;
    Book book(fake);
    addSynced(fake, book);
    fake.queueSnapshot(kSym, makeSnapshot(110, {{"100", "10"}}, {{"101", "10"}}));
    REQUIRE(fake.emit(kSym, makeEvent(103, 104, {{"100", "3"}}, {})));
    REQUIRE(fake.emit(kSym, makeEvent(105, 106, {{"100", "5"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 110));
    REQUIRE(fake.emit(kSym, makeEvent(111, 111, {}, {{"101", "11"}})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 111));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "10"}}, {{"101", "11"}}, 111});
    CHECK(fake.snapshotRequests(kSym) == 2);
}

// What: the retry limit: when resync snapshots keep failing to close the gap, the worker makes
// three resync attempts and gives up at the fourth consecutive gap: the symbol is terminated,
// "<SYMBOL> too many recovery attempts try adding back symbol." is printed, its stream is stopped
// and printing it shows "symbol terminated".
// How: sync at 100; script three more snapshots that are all still 100; send [105,105]. Expect
// 4 snapshot requests in total (none unscripted), then the termination signs above.
TEST_CASE("Recovery - gives up after three resync attempts that do not close the gap") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    for (int i = 0; i < 3; ++i) fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(fake.emit(kSym, makeEvent(105, 105, {{"100", "5"}}, {})));
    REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
    REQUIRE(out.waitFor(kFailureSuffix));
    REQUIRE(waitForStreamStopped(fake));
    CHECK(out.str() == kSym + " too many recovery attempts" + kFailureSuffix);
    CHECK(fake.snapshotRequests(kSym) == 4);
    CHECK(fake.unscriptedSnapshotRequests() == 0);
    CHECK(BookTestAccess::contains(book, kSym));
    out.clear();
    book.printSymbolTree(kSym);
    CHECK(out.str() == "symbol terminated\n");
}

// What: the attempt budget is per gap: it resets after a successful update, so two separate gaps
// that each need three resyncs both recover.
// How: sync at 100. Gap 1: [103,103] with resync snapshots 100, 100, 102. Gap 2: [110,110] with
// resync snapshots 103, 103, 109. Both events apply; not terminated; 1 + 3 + 3 snapshot requests.
TEST_CASE("Recovery - attempt budget resets after a successful update") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    fake.queueSnapshot(kSym, makeSnapshot(102, {{"100", "2"}}, {{"101", "1"}}));
    REQUIRE(fake.emit(kSym, makeEvent(103, 103, {{"100", "3"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 103));

    fake.queueSnapshot(kSym, makeSnapshot(103, {{"100", "3"}}, {{"101", "1"}}));
    fake.queueSnapshot(kSym, makeSnapshot(103, {{"100", "3"}}, {{"101", "1"}}));
    fake.queueSnapshot(kSym, makeSnapshot(109, {{"100", "9"}}, {{"101", "1"}}));
    REQUIRE(fake.emit(kSym, makeEvent(110, 110, {}, {{"101", "10"}})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 110));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "9"}}, {{"101", "10"}}, 110});
    CHECK_FALSE(BookTestAccess::terminated(book, kSym));
    CHECK(fake.snapshotRequests(kSym) == 7);
    CHECK(out.str().empty());
}

// What: a resync snapshot request that fails ends the worker at once: there is no retry for a
// failed request, only for snapshots that do not close the gap (characterizes the current design;
// a transient REST error during a resync terminates the symbol).
// How: sync at 100; the resync request throws (network error / -1121); send [105,105]; the symbol
// is terminated after exactly one resync request and the failure line is printed.
TEST_CASE("Recovery - failed resync request terminates the symbol at once (current design)") {
    SUBCASE("network error") {
        FakeConnector fake;
        CoutCapture out;
        Book book(fake);
        addSynced(fake, book);
        fake.queueSnapshotError(kSym, restNetworkError());
        REQUIRE(fake.emit(kSym, makeEvent(105, 105)));
        REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
        REQUIRE(out.waitFor(kFailureSuffix));
        CHECK(out.str().rfind(kSym + " ", 0) == 0);
        CHECK(fake.snapshotRequests(kSym) == 2);
    }
    SUBCASE("symbol no longer valid") {
        FakeConnector fake;
        CoutCapture out;
        Book book(fake);
        addSynced(fake, book);
        fake.queueSnapshotError(kSym, unknownSymbolError());
        REQUIRE(fake.emit(kSym, makeEvent(105, 105)));
        REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
        REQUIRE(out.waitFor(kFailureSuffix));
        CHECK(out.str().rfind(kSym + " ", 0) == 0);
        CHECK(fake.snapshotRequests(kSym) == 2);
    }
}

// What: a malformed resync snapshot ends the worker without touching the book (applySnapshot
// validates everything before swapping trees).
// How: sync at 100, apply 101 (bid 100/2); the resync snapshot 110 has a non-numeric bid; send
// [105,105]. The symbol is terminated and its book is still exactly the 101 book.
TEST_CASE("Recovery - malformed resync snapshot terminates without changing the book") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"100", "2"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 101));
    fake.queueSnapshot(kSym, makeSnapshot(110, {{"99", "9"}, {"abc", "1"}}, {{"101", "9"}}));
    REQUIRE(fake.emit(kSym, makeEvent(105, 105)));
    REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
    REQUIRE(out.waitFor(kFailureSuffix));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "2"}}, {{"101", "1"}}, 101});
}

// What: events that arrive while the resync snapshot is being fetched are queued and applied
// after it, in order.
// How: sync at 100; the resync snapshot handler (running on the worker) first delivers [106,106]
// and [107,107] through the fake, then returns snapshot 105; send [103,103] to cause the gap.
// Expect ID 107 with both events applied on top of snapshot 105.
TEST_CASE("Recovery - events arriving during the resync are applied after it") {
    FakeConnector fake;
    Book book(fake);
    addSynced(fake, book);
    fake.queueSnapshotHandler(kSym, [&](const std::string&) {
        fake.emit(kSym, makeEvent(106, 106, {{"100", "6"}}, {}));
        fake.emit(kSym, makeEvent(107, 107, {}, {{"101", "7"}}));
        return makeSnapshot(105, {{"100", "5"}}, {{"101", "5"}});
    });
    REQUIRE(fake.emit(kSym, makeEvent(103, 103, {{"100", "3"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 107));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "6"}}, {{"101", "7"}}, 107});
    CHECK(fake.snapshotRequests(kSym) == 2);
}

// What: after the worker gave up, adding the symbol again starts a fresh, working sync.
// How: make the worker give up (three stale resync snapshots), then script snapshot 300 and add
// again: OK, a new connection, the book is snapshot 300 and event 301 applies.
TEST_CASE("Recovery - terminated symbol resyncs when added again") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    for (int i = 0; i < 3; ++i) fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(fake.emit(kSym, makeEvent(105, 105)));
    REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
    REQUIRE(out.waitFor(kFailureSuffix));

    fake.queueSnapshot(kSym, makeSnapshot(300, {{"95", "1"}}, {{"105", "1"}}));
    CHECK(book.addSymbol(kSym) == OK);
    CHECK(fake.newestConnection(kSym)->id == 2);
    CHECK(fake.openConnections() == 1);
    REQUIRE(fake.emit(kSym, makeEvent(301, 301, {{"95", "3"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 301));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"95", "3"}}, {{"105", "1"}}, 301});
}

}
