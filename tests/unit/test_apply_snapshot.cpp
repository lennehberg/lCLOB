// Unit tests of Book::applySnapshot (src/Book.cpp): replacing a symbol's book with a REST depth
// snapshot. Called directly (BookTestAccess) on a SymbolStruct created for the test, so no worker
// thread runs. The key property: a rejected snapshot changes nothing (no partial overwrite).
#include "BookTestAccess.h"
#include "FakeConnector.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <stdexcept>
#include <string>
#include <vector>

using namespace clobtest;

namespace {

// A Book plus one SymbolStruct that is not registered in it (no worker), over a fake connector.
struct SnapshotFixture {
    FakeConnector fake;
    Book book{fake};
    SymbolStruct symbol{"BTCUSDT", fake};

    void apply(const DepthSnapshot& snapshot) { BookTestAccess::applySnapshot(book, symbol, snapshot); }
    BookState state() { return BookTestAccess::state(symbol); }
};

// The book every rejection test starts from.
const BookState kPrevious{{{"100", "1"}, {"99", "2"}}, {{"101", "1"}}, 10};
DepthSnapshot previousSnapshot() {
    return makeSnapshot(10, {{"100", "1"}, {"99", "2"}}, {{"101", "1"}});
}

}

TEST_SUITE("unit") {

// What: a valid snapshot becomes the book: both sides in best-first order, canonical numbers, and
// the snapshot's lastUpdateId.
// How: apply rows given out of order with Binance-style trailing zeros; compare the exact state.
TEST_CASE("applySnapshot - valid snapshot sets both sides and the update ID") {
    SnapshotFixture f;
    f.apply(makeSnapshot(1027024, {{"3.99000000", "1.00000000"}, {"4.00000000", "431.00000000"}},
                         {{"4.10000000", "0.50000000"}, {"4.00000200", "12.00000000"}}));
    CHECK(f.state() == BookState{{{"4", "431"}, {"3.99", "1"}}, {{"4.000002", "12"}, {"4.1", "0.5"}}, 1027024});
}

// What: a snapshot decoded from Binance's JSON (with the connector's own decoder) is applied.
// How: the GET /api/v3/depth example from the Binance documentation; compare the exact state.
TEST_CASE("applySnapshot - snapshot decoded from Binance JSON is applied") {
    SnapshotFixture f;
    f.apply(snapshotFromJson(R"({"lastUpdateId":1027024,
        "bids":[["4.00000000","431.00000000"]],"asks":[["4.00000200","12.00000000"]]})"));
    CHECK(f.state() == BookState{{{"4", "431"}}, {{"4.000002", "12"}}, 1027024});
}

// What: a new snapshot replaces the book completely; it is not merged with the old levels.
// How: apply snapshot 10, then snapshot 20 with different prices; only snapshot 20's levels remain.
TEST_CASE("applySnapshot - a new snapshot replaces the whole book") {
    SnapshotFixture f;
    f.apply(previousSnapshot());
    f.apply(makeSnapshot(20, {{"98", "2"}}, {{"102", "3"}, {"103", "4"}}));
    CHECK(f.state() == BookState{{{"98", "2"}}, {{"102", "3"}, {"103", "4"}}, 20});
}

// What: present-but-empty bids/asks arrays give empty sides.
// How: apply the previous book, then snapshot 30 with both arrays empty.
TEST_CASE("applySnapshot - empty sides give an empty book") {
    SnapshotFixture f;
    f.apply(previousSnapshot());
    f.apply(makeSnapshot(30));
    CHECK(f.state() == BookState{{}, {}, 30});
}

// What: a snapshot without lastUpdateId, bids or asks is rejected and nothing changes.
// How: for each missing field, apply over the previous book; expect std::runtime_error and the
// exact previous state (levels and update ID).
TEST_CASE("applySnapshot - snapshot missing a field is rejected without changes") {
    for (const std::string field : {"lastUpdateId", "bids", "asks"}) {
        CAPTURE(field);
        SnapshotFixture f;
        f.apply(previousSnapshot());
        auto snapshot = makeSnapshot(20, {{"98", "2"}}, {{"102", "3"}});
        if (field == "lastUpdateId") snapshot.last_update_id.reset();
        if (field == "bids") snapshot.bids.reset();
        if (field == "asks") snapshot.asks.reset();
        CHECK_THROWS_AS(f.apply(snapshot), std::runtime_error);
        CHECK(f.state() == kPrevious);
    }
}

// What: a negative lastUpdateId is rejected and nothing changes.
// How: apply snapshot -1 over the previous book; expect std::runtime_error and the previous state.
TEST_CASE("applySnapshot - negative update ID is rejected without changes") {
    SnapshotFixture f;
    f.apply(previousSnapshot());
    CHECK_THROWS_AS(f.apply(makeSnapshot(-1, {{"98", "2"}}, {{"102", "3"}})), std::runtime_error);
    CHECK(f.state() == kPrevious);
}

// What: a snapshot with any invalid row is rejected as a whole: no partial overwrite of either
// side or of the update ID, wherever the bad row is.
// How: over the previous book apply snapshots (ID 20, otherwise valid rows) with a bad row first
// or last, in bids or asks: 1 or 3 fields, non-numeric text, zero or negative price, negative
// quantity. Each throws (std::runtime_error, or std::invalid_argument for non-numeric text) and
// the state equals the previous book exactly.
TEST_CASE("applySnapshot - invalid row is rejected without partial overwrite") {
    struct Case {
        const char* what;
        Levels bids;
        Levels asks;
        bool nonNumeric;
    };
    const std::vector<Case> cases{
        {"1-field bid row last", {{"98", "1"}, {"97", "1"}, {"96"}}, {{"102", "1"}}, false},
        {"3-field ask row first", {{"98", "1"}}, {{"102", "1", "9"}, {"103", "1"}}, false},
        {"non-numeric bid price", {{"98", "1"}, {"abc", "1"}}, {{"102", "1"}}, true},
        {"non-numeric ask quantity", {{"98", "1"}}, {{"102", "1"}, {"103", "1.2.3"}}, true},
        {"zero ask price", {{"98", "1"}}, {{"0", "1"}}, false},
        {"negative bid price", {{"-98", "1"}}, {{"102", "1"}}, false},
        {"negative ask quantity", {{"98", "1"}}, {{"102", "1"}, {"103", "-1"}}, false},
    };
    for (const auto& c : cases) {
        CAPTURE(c.what);
        SnapshotFixture f;
        f.apply(previousSnapshot());
        const auto snapshot = makeSnapshot(20, c.bids, c.asks);
        if (c.nonNumeric) {
            CHECK_THROWS_AS(f.apply(snapshot), std::invalid_argument);
        } else {
            CHECK_THROWS_AS(f.apply(snapshot), std::runtime_error);
        }
        CHECK(f.state() == kPrevious);
    }
}

// What: lastUpdateId 0 is accepted (only negative IDs are rejected). Characterizes the design.
// How: apply snapshot 0 with one level per side.
TEST_CASE("applySnapshot - zero update ID is accepted (current design)") {
    SnapshotFixture f;
    f.apply(makeSnapshot(0, {{"100", "1"}}, {{"101", "1"}}));
    CHECK(f.state() == BookState{{{"100", "1"}}, {{"101", "1"}}, 0});
}

// What: a zero-quantity row in a snapshot (never sent by Binance) is silently skipped rather than
// rejected. Characterizes the design.
// How: snapshot with bids 100/0 and 99/1; the book has only 99/1.
TEST_CASE("applySnapshot - zero-quantity rows are skipped (current design)") {
    SnapshotFixture f;
    f.apply(makeSnapshot(5, {{"100", "0"}, {"99", "1"}}, {{"101", "1"}}));
    CHECK(f.state() == BookState{{{"99", "1"}}, {{"101", "1"}}, 5});
}

// What: duplicate prices in a snapshot (never sent by Binance) keep the last row. Characterizes
// the design.
// How: bids 100/1 then 100.0/2; the book has one level 100/2.
TEST_CASE("applySnapshot - duplicate prices keep the last row (current design)") {
    SnapshotFixture f;
    f.apply(makeSnapshot(5, {{"100", "1"}, {"100.0", "2"}}, {}));
    CHECK(f.state() == BookState{{{"100", "2"}}, {}, 5});
}

// What: a snapshot older than the current book is applied anyway (applySnapshot does not compare
// IDs; resyncing relies on it). Characterizes the design.
// How: apply snapshot 50, then snapshot 40; the book is snapshot 40.
TEST_CASE("applySnapshot - older snapshot is applied (current design)") {
    SnapshotFixture f;
    f.apply(makeSnapshot(50, {{"100", "1"}}, {}));
    f.apply(makeSnapshot(40, {{"90", "1"}}, {}));
    CHECK(f.state() == BookState{{{"90", "1"}}, {}, 40});
}

// What: a crossed snapshot (best bid above best ask) is not rejected. Characterizes the design.
// How: bids 101/1, asks 100/1; applied as given.
TEST_CASE("applySnapshot - crossed book is not rejected (current design)") {
    SnapshotFixture f;
    f.apply(makeSnapshot(7, {{"101", "1"}}, {{"100", "1"}}));
    CHECK(f.state() == BookState{{{"101", "1"}}, {{"100", "1"}}, 7});
}

// What: a malformed initial snapshot makes addSymbol fail cleanly: ADD_FAILED, no symbol, no
// worker, the WebSocket connection released.
// How: one add whose snapshot lacks asks, one whose snapshot has a 3-field row; after each, the
// symbol is absent and the fake has no open connection or live subscription.
TEST_CASE("applySnapshot - malformed initial snapshot makes addSymbol fail cleanly") {
    FakeConnector fake;
    Book book(fake);
    auto noAsks = makeSnapshot(100, {{"100", "1"}});
    noAsks.asks.reset();
    fake.queueSnapshot("BTCUSDT", noAsks);
    fake.queueSnapshot("ETHUSDT", makeSnapshot(100, {{"100", "1", "2"}}, {}));

    CHECK(book.addSymbol("BTCUSDT") == ADD_FAILED);
    CHECK(book.addSymbol("ETHUSDT") == ADD_FAILED);
    CHECK_FALSE(BookTestAccess::contains(book, "BTCUSDT"));
    CHECK_FALSE(BookTestAccess::contains(book, "ETHUSDT"));
    CHECK(fake.openConnections() == 0);
    CHECK(fake.liveSubscriptions() == 0);
    CHECK(fake.snapshotRequests("BTCUSDT") == 1);
    CHECK(fake.snapshotRequests("ETHUSDT") == 1);
}

}
