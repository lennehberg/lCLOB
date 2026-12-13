// Tests of Book::performUpdate (src/Book.cpp), at two levels:
//  - direct calls (BookTestAccess) with batches that satisfy its precondition, i.e. batches that
//    checkEvents accepted (right symbol, U/u and both sides present, contiguous);
//  - malformed payloads through the real pipeline: fake connection -> SymbolStream queue -> worker
//    (checkEvents, then performUpdate). Malformed rows are only detected while applying, so they
//    end the worker; events that fail the sequence/shape check are dropped instead.
#include "BookInternal.h"
#include "BookTestAccess.h"
#include "FakeConnector.h"
#include "ReferenceBook.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <stdexcept>
#include <string>

using namespace clobtest;

namespace {

const std::string kSym = "BTCUSDT";
const std::string kFailureSuffix = " try adding back symbol.\n";

// A Book plus one SymbolStruct that is not registered in it (no worker), over a fake connector.
struct DirectFixture {
    FakeConnector fake;
    Book book{fake};
    SymbolStruct symbol{kSym, fake};

    DirectFixture() {
        BookTestAccess::applySnapshot(book, symbol,
                                      makeSnapshot(100, {{"100", "1"}, {"99", "2"}}, {{"101", "1"}, {"102", "2"}}));
    }
    BookState state() { return BookTestAccess::state(symbol); }
};

// Waits until the newest connection of `symbol` was unsubscribed and disconnected.
bool waitForStreamStopped(FakeConnector& fake, const std::string& symbol) {
    return waitUntil([&] {
        const auto record = fake.newestConnection(symbol);
        return record && record->unsubscribeCalls >= 1 && record->disconnectCalls >= 1;
    });
}

// Adds kSym from snapshot 100 (bid 100/1, ask 101/1).
void addSynced(FakeConnector& fake, Book& book) {
    fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(book.addSymbol(kSym) == OK);
}

// Emits `bad` after one valid event and checks the whole termination path; returns the failure
// line printed by the worker.
std::string expectTermination(const DepthEvent& bad) {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"100", "2"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 101));

    REQUIRE(fake.emit(kSym, bad));
    REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
    REQUIRE(out.waitFor(kFailureSuffix));
    REQUIRE(waitForStreamStopped(fake, kSym));
    const std::string failure = out.str();

    CHECK(BookTestAccess::contains(book, kSym));               // still watched, marked terminated
    CHECK(BookTestAccess::lastUpdateID(book, kSym) == 101);    // the bad event did not complete
    CHECK_FALSE(fake.emit(kSym, makeEvent(103, 103)));         // stream stopped: nothing delivered
    out.clear();
    book.printSymbolTree(kSym);
    CHECK(out.str() == "symbol terminated\n");
    return failure;
}

}

TEST_SUITE("unit") {

// What: a valid batch is applied event by event: sets, replacements and deletions on both sides;
// lastUpdateID becomes the last event's u; the batch is consumed.
// How: from snapshot 100 (bids 100/1 99/2, asks 101/1 102/2) apply [101,101] bid 100->3 and ask
// 101 removed, [102,103] bid 98/1 and ask 103/1, [104,104] bid 99 removed and ask 101/4. The
// expected book was worked out by hand.
TEST_CASE("performUpdate - applies a valid batch in order and consumes it") {
    DirectFixture f;
    Batch batch{makeEvent(101, 101, {{"100", "3"}}, {{"101", "0"}}),
                makeEvent(102, 103, {{"98", "1"}}, {{"103", "1"}}),
                makeEvent(104, 104, {{"99", "0"}}, {{"101", "4"}})};
    BookTestAccess::performUpdate(f.book, f.symbol, batch);
    CHECK(batch.empty());
    CHECK(f.state() == BookState{{{"100", "3"}, {"98", "1"}}, {{"101", "4"}, {"102", "2"}, {"103", "1"}}, 104});
}

// What: performUpdate itself skips events whose u is not newer than the book (its own guard, in
// addition to checkEvents).
// How: from snapshot 100 apply [95,100] (would set bid 100 to 9) and [101,101] bid 99/5; only the
// second takes effect.
TEST_CASE("performUpdate - events already covered by the book are skipped") {
    DirectFixture f;
    Batch batch{makeEvent(95, 100, {{"100", "9"}}, {}), makeEvent(101, 101, {{"99", "5"}}, {})};
    BookTestAccess::performUpdate(f.book, f.symbol, batch);
    CHECK(batch.empty());
    CHECK(f.state() == BookState{{{"100", "1"}, {"99", "5"}}, {{"101", "1"}, {"102", "2"}}, 101});
}

// What: an empty batch changes nothing.
// How: apply an empty batch to snapshot 100; the state is unchanged.
TEST_CASE("performUpdate - empty batch changes nothing") {
    DirectFixture f;
    Batch batch;
    BookTestAccess::performUpdate(f.book, f.symbol, batch);
    CHECK(f.state() == BookState{{{"100", "1"}, {"99", "2"}}, {{"101", "1"}, {"102", "2"}}, 100});
}

// What: a long valid batch gives the same book as the independent reference model.
// How: apply an ExchangeSimulator snapshot, then one batch of 300 simulated events; compare with
// the simulator's ReferenceBook.
TEST_CASE("performUpdate - long batch matches the reference model") {
    FakeConnector fake;
    Book book(fake);
    SymbolStruct symbol(kSym, fake);
    ExchangeSimulator exchange(kSym, 11);
    BookTestAccess::applySnapshot(book, symbol, exchange.snapshot());
    Batch batch;
    for (int i = 0; i < 300; ++i) batch.push_back(exchange.next());
    BookTestAccess::performUpdate(book, symbol, batch);
    CHECK(BookTestAccess::state(symbol) == exchange.book().state());
}

// What: when a row fails inside performUpdate, performUpdate itself marks the symbol terminated,
// under the book mutex, before the error leaves it. The rows applied before the failure stay in
// the book (non-atomic, current design); this flag is what keeps a concurrent print from showing
// that half-applied book as valid -- a print right after the failure says "symbol terminated",
// with no window before the worker's own failure handling runs.
// How: a batch that checkEvents accepts (it does not look at rows): [101,101] bid 100/3, then
// [102,102] with bid 98/1 followed by a 3-field row. Call performUpdate directly -- no worker, so
// nothing else can set the flag -- and expect the error; the flag is already set, printTrees
// prints "symbol terminated", and the book holds event 101 plus bid 98 (ID still 101).
TEST_CASE("performUpdate - a failing row marks the symbol terminated before the error leaves it") {
    CoutCapture out;
    DirectFixture f;
    Batch batch{makeEvent(101, 101, {{"100", "3"}}, {}),
                makeEvent(102, 102, {{"98", "1"}, {"97", "1", "1"}}, {})};
    REQUIRE(book_internal::checkEvents(batch, 100, kSym));
    REQUIRE(batch.size() == 2);
    REQUIRE_FALSE(f.symbol.terminated.load());
    CHECK_THROWS_WITH_AS(BookTestAccess::performUpdate(f.book, f.symbol, batch), "malformed price level",
                         std::runtime_error);
    CHECK(f.symbol.terminated.load());
    BookTestAccess::printTrees(f.book, f.symbol);
    CHECK(out.str() == "symbol terminated\n");
    CHECK(f.state() == BookState{{{"100", "3"}, {"99", "2"}, {"98", "1"}}, {{"101", "1"}, {"102", "2"}}, 101});
}

// What: an event with a row that does not have two fields ends the symbol's worker: it is marked
// terminated, prints "<SYMBOL> malformed price level try adding back symbol.", stops its stream,
// and printing the symbol shows "symbol terminated".
// How: sync from snapshot 100, apply event 101, emit event 102 with a 3-field bid row; check the
// exact message, the update ID (101), the stopped stream and the print.
TEST_CASE("performUpdate - row with the wrong number of fields terminates the symbol") {
    const auto failure = expectTermination(makeEvent(102, 102, {{"100", "1", "7"}}, {}));
    CHECK(failure == kSym + " malformed price level" + kFailureSuffix);
}

// What: invalid values detected while applying (non-numeric price, negative quantity, zero
// price) end the worker the same way.
// How: as above with each bad event; the message is "<SYMBOL> <error> try adding back symbol.":
// exact for the book's own checks, prefix and suffix only for the decimal library's error.
TEST_CASE("performUpdate - invalid price or quantity terminates the symbol") {
    SUBCASE("non-numeric price") {
        const auto failure = expectTermination(makeEvent(102, 102, {}, {{"abc", "1"}}));
        CHECK(failure.rfind(kSym + " ", 0) == 0);
        CHECK(failure.size() > kSym.size() + 1 + kFailureSuffix.size());
        CHECK(failure.substr(failure.size() - kFailureSuffix.size()) == kFailureSuffix);
    }
    SUBCASE("negative quantity") {
        const auto failure = expectTermination(makeEvent(102, 102, {{"99", "-1"}}, {}));
        CHECK(failure == kSym + " Invalid price or quantity" + kFailureSuffix);
    }
    SUBCASE("zero price") {
        const auto failure = expectTermination(makeEvent(102, 102, {}, {{"0", "1"}}));
        CHECK(failure == kSym + " Invalid price or quantity" + kFailureSuffix);
    }
}

// What: within one batch, the valid events before a malformed one are applied, and so are the
// valid rows of the malformed event before its bad row: the in-memory book is left half-updated.
// Characterizes the current design: the symbol is terminated, so printing never shows it.
// How: emit [101,101] bid 100/2 and [102,102] with rows 99/7 then a 1-field row from the
// onSubscribed hook, so both are queued before the snapshot and form the worker's first batch.
// After termination: lastUpdateID 101, bids 100/2 and 99/7.
TEST_CASE("performUpdate - updates before a malformed row stay applied (current design)") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    fake.onSubscribed(kSym, [&] {
        fake.emit(kSym, makeEvent(101, 101, {{"100", "2"}}, {}));
        fake.emit(kSym, makeEvent(102, 102, {{"99", "7"}, {"98"}}, {}));
    });
    addSynced(fake, book);
    REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
    REQUIRE(out.waitFor(kFailureSuffix));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "2"}, {"99", "7"}}, {{"101", "1"}}, 101});
}

// What: events rejected by the sequence/shape check (other symbol, missing bids, U > u, missing
// u) are dropped, not fatal: the book is unchanged, no resync, the worker keeps running.
// How: after syncing at 100, emit those four events, then a valid sentinel [101,101] bid 100/5;
// wait for ID 101; the book has only the sentinel's change, one snapshot request, no output.
TEST_CASE("performUpdate - events failing validation are dropped without terminating") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    auto noBids = makeEvent(101, 101, {{"100", "9"}}, {});
    noBids.b.reset();
    auto noLast = makeEvent(101, 101, {{"100", "9"}}, {});
    noLast.u.reset();
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"100", "9"}}, {}, "ETHUSDT")));
    REQUIRE(fake.emit(kSym, noBids));
    REQUIRE(fake.emit(kSym, makeEvent(102, 101, {{"100", "9"}}, {})));
    REQUIRE(fake.emit(kSym, noLast));
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"100", "5"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 101));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "5"}}, {{"101", "1"}}, 101});
    CHECK_FALSE(BookTestAccess::terminated(book, kSym));
    CHECK(fake.snapshotRequests(kSym) == 1);
    CHECK(out.str().empty());
}

// What: a dropped event that leaves a hole in the sequence leads to a resync from a new snapshot,
// not to termination.
// How: after syncing at 100, emit [101,101] for ETHUSDT (dropped) and [102,102]; the gap makes
// the worker fetch the scripted snapshot 105; event 102 is then stale; event [106,106] applies on
// top. Expect two snapshot requests and the exact final book.
TEST_CASE("performUpdate - dropped event leaving a hole triggers a resync") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    fake.queueSnapshot(kSym, makeSnapshot(105, {{"100", "9"}}, {{"101", "9"}}));
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"100", "3"}}, {}, "ETHUSDT")));
    REQUIRE(fake.emit(kSym, makeEvent(102, 102, {{"100", "4"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 105));
    REQUIRE(fake.emit(kSym, makeEvent(106, 106, {{"100", "6"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 106));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", "6"}}, {{"101", "9"}}, 106});
    CHECK(fake.snapshotRequests(kSym) == 2);
    CHECK_FALSE(BookTestAccess::terminated(book, kSym));
    CHECK(out.str().empty());
}

// What: after a malformed event terminated the symbol, adding it again succeeds and resyncs on a
// new connection, and the old connection is released.
// How: terminate with a 3-field row, script snapshot 200, addSymbol -> OK (not DUPLICATE); the
// newest connection is a new one, the old one is destroyed, the state is snapshot 200, and event
// 201 applies.
TEST_CASE("performUpdate - terminated symbol can be added again") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"100", "1", "1"}}, {})));
    REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
    REQUIRE(out.waitFor(kFailureSuffix));

    fake.queueSnapshot(kSym, makeSnapshot(200, {{"90", "1"}}, {{"110", "1"}}));
    CHECK(book.addSymbol(kSym) == OK);
    CHECK_FALSE(BookTestAccess::terminated(book, kSym));
    CHECK(fake.connectCalls() == 2);
    CHECK(fake.openConnections() == 1);
    CHECK(fake.newestConnection(kSym)->id == 2);
    CHECK(fake.connections().front().destroyed);
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"90", "1"}}, {{"110", "1"}}, 200});
    REQUIRE(fake.emit(kSym, makeEvent(201, 201, {{"90", "2"}}, {})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 201));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"90", "2"}}, {{"110", "1"}}, 201});
}

}
