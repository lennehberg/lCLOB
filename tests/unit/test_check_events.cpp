// Unit tests of book_internal::checkEvents (src/Book.cpp): the sequence check that decides
// whether a batch of buffered diff events can be applied after lastUpdateID, and the event-level
// filtering it does first (symbol, update IDs, presence of both sides).
//
// Every expectation is written out by hand from the Binance local-order-book rules: drop events
// with u <= last; the first kept event must have U <= last + 1; each following event must start
// at most one past the previous one's u; otherwise there is a gap. Each case checks both the
// return value and the exact (U, u) list left in the batch.
#include "BookInternal.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <cstdint>
#include <limits>
#include <utility>
#include <vector>

using namespace clobtest;
using book_internal::checkEvents;

namespace {

using IdRange = std::pair<std::int64_t, std::int64_t>;
using IdList = std::vector<IdRange>;

// (U, u) of each event left in the batch, in order. Events without IDs show as (-999, -999).
IdList ids(const Batch& batch) {
    IdList out;
    for (const auto& event : batch) {
        out.emplace_back(event.u_uppercase.value_or(-999), event.u.value_or(-999));
    }
    return out;
}

DepthEvent ev(std::int64_t first, std::int64_t last, const std::string& symbol = "BTCUSDT") {
    return makeEvent(first, last, {{"100", "1"}}, {{"101", "1"}}, symbol);
}

constexpr std::int64_t kMax = std::numeric_limits<std::int64_t>::max();

}

TEST_SUITE("unit") {

// What: an empty batch passes the check.
// How: check an empty batch after ID 100; expect true and still empty.
TEST_CASE("checkEvents - empty batch is accepted") {
    Batch batch;
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(batch.empty());
}

// What: events that continue the book exactly (U = last + 1, then U = previous u + 1) are kept.
// How: last = 100, events [101,101] and [102,104]; expect true and both events unchanged.
TEST_CASE("checkEvents - contiguous events are kept") {
    Batch batch{ev(101, 101), ev(102, 104)};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{101, 101}, {102, 104}});
}

// What: the first event may straddle last + 1 (U <= last + 1 <= u), as after a snapshot.
// How: last = 100 with [95,105], and separately with [90,101] (u = last + 1 exactly); both kept.
TEST_CASE("checkEvents - first event straddling the last update ID is kept") {
    Batch straddling{ev(95, 105)};
    CHECK(checkEvents(straddling, 100, "BTCUSDT"));
    CHECK(ids(straddling) == IdList{{95, 105}});

    Batch touching{ev(90, 101)};
    CHECK(checkEvents(touching, 100, "BTCUSDT"));
    CHECK(ids(touching) == IdList{{90, 101}});
}

// What: events entirely covered by the book (u <= last) are dropped; later ones are kept.
// How: last = 100, events [90,95], [96,100], [101,102]; expect true and only [101,102] left.
TEST_CASE("checkEvents - stale events are dropped") {
    Batch batch{ev(90, 95), ev(96, 100), ev(101, 102)};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{101, 102}});
}

// What: a batch that is entirely stale is accepted and emptied (nothing to apply, no resync).
// How: last = 100, events [1,50] and [51,100]; expect true and an empty batch.
TEST_CASE("checkEvents - fully stale batch is accepted and emptied") {
    Batch batch{ev(1, 50), ev(51, 100)};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(batch.empty());
}

// What: a first event that starts after last + 1 means updates were missed (gap).
// How: last = 100, events [102,103] and [104,105]; expect false and the batch untouched, so the
// events can be re-checked against a new snapshot.
TEST_CASE("checkEvents - gap before the first event is rejected") {
    Batch batch{ev(102, 103), ev(104, 105)};
    CHECK_FALSE(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{102, 103}, {104, 105}});
}

// What: a gap between two events of one batch is detected; the stale events seen before the gap
// are already dropped, the valid prefix and everything from the gap on stay in the batch.
// How: last = 100, events [99,100] (stale), [101,102], [104,105] (gap: 103 missing), [106,106];
// expect false and [101,102], [104,105], [106,106] left.
TEST_CASE("checkEvents - gap inside a batch is rejected") {
    Batch batch{ev(99, 100), ev(101, 102), ev(104, 105), ev(106, 106)};
    CHECK_FALSE(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{101, 102}, {104, 105}, {106, 106}});
}

// What: an event delivered twice (e.g. around a connection renewal) is applied once.
// How: last = 100, events [101,102], [101,102], [103,103]; the repeat is stale once the first
// copy is accepted, so expect true and [101,102], [103,103].
TEST_CASE("checkEvents - repeated event within a batch is dropped") {
    Batch batch{ev(101, 102), ev(101, 102), ev(103, 103)};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{101, 102}, {103, 103}});
}

// What: overlapping ranges ([101,105] then [103,107]) are accepted: the rule only requires that
// an event does not start after previous u + 1. Characterizes the current design; Binance's
// stream normally has U = previous u + 1 exactly.
// How: last = 100; expect true and both events kept.
TEST_CASE("checkEvents - overlapping event ranges are accepted (current design)") {
    Batch batch{ev(101, 105), ev(103, 107)};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{101, 105}, {103, 107}});
}

// What: events out of order look like a gap (the check does not sort).
// How: last = 100, events [103,104] then [101,102]; expect false and both kept.
TEST_CASE("checkEvents - out of order events are reported as a gap") {
    Batch batch{ev(103, 104), ev(101, 102)};
    CHECK_FALSE(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{103, 104}, {101, 102}});
}

// What: update IDs at the top of the int64 range do not overflow last + 1.
// How: last = max - 2 with [max - 1, max] (kept, true); last = max with [max, max] (stale,
// dropped, true).
TEST_CASE("checkEvents - update IDs near the int64 maximum do not overflow") {
    Batch nearMax{ev(kMax - 1, kMax)};
    CHECK(checkEvents(nearMax, kMax - 2, "BTCUSDT"));
    CHECK(ids(nearMax) == IdList{{kMax - 1, kMax}});

    Batch atMax{ev(kMax, kMax)};
    CHECK(checkEvents(atMax, kMax, "BTCUSDT"));
    CHECK(atMax.empty());
}

// What: events for another symbol, without a symbol, or with a differently cased symbol are
// dropped (the symbol must match exactly).
// How: last = 100, events [101,101] for ETHUSDT, [101,101] without s, [101,101] for "btcusdt",
// then [101,102] for BTCUSDT; expect true and only [101,102].
TEST_CASE("checkEvents - events of another or missing symbol are dropped") {
    auto noSymbol = ev(101, 101);
    noSymbol.s.reset();
    Batch batch{ev(101, 101, "ETHUSDT"), noSymbol, ev(101, 101, "btcusdt"), ev(101, 102)};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{101, 102}});
}

// What: events without U, without u, or with U > u are dropped.
// How: last = 100, those three malformed events then [101,101]; expect true and only [101,101].
TEST_CASE("checkEvents - events with missing or inverted update IDs are dropped") {
    auto noFirst = ev(101, 101);
    noFirst.u_uppercase.reset();
    auto noLast = ev(101, 101);
    noLast.u.reset();
    Batch batch{noFirst, noLast, ev(103, 102), ev(101, 101)};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{101, 101}});
}

// What: events with no bids or no asks array are dropped; present-but-empty arrays are fine.
// How: last = 100, [101,101] without b, [101,102] without a, [101,103] with both arrays empty;
// expect true and only [101,103].
TEST_CASE("checkEvents - events without a bids or asks array are dropped") {
    auto noBids = ev(101, 101);
    noBids.b.reset();
    auto noAsks = ev(101, 102);
    noAsks.a.reset();
    Batch batch{noBids, noAsks, makeEvent(101, 103, {}, {})};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{101, 103}});
}

// What: events with a negative update ID are dropped.
// How: last = 100, [-5,101] and [-2,-1], then [101,101]; expect true and only [101,101].
TEST_CASE("checkEvents - events with negative update IDs are dropped") {
    Batch batch{ev(-5, 101), ev(-2, -1), ev(101, 101)};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{101, 101}});
}

// What: a dropped event does not advance the sequence, so an event that only continues through
// it is a gap (the book resyncs rather than skipping the dropped event's updates).
// How: last = 100, [101,101] for ETHUSDT (dropped) then [102,102]; expect false with only
// [102,102] left.
TEST_CASE("checkEvents - a dropped event cannot bridge a gap") {
    Batch batch{ev(101, 101, "ETHUSDT"), ev(102, 102)};
    CHECK_FALSE(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{102, 102}});
}

// What: the boundary between sequence validation and payload validation: checkEvents does not
// look at price levels; malformed rows are left to updateTree.
// How: last = 100, [101,101] with a one-field bid row and [102,102] with a non-numeric ask; both
// pass (true) and stay in the batch.
TEST_CASE("checkEvents - price levels are not validated by the sequence check") {
    Batch batch{makeEvent(101, 101, {{"abc"}}, {}), makeEvent(102, 102, {}, {{"-1", "x"}})};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{101, 101}, {102, 102}});
}

// What: a realistic mixed batch keeps exactly the applicable events, in order.
// How: last = 100: [90,95] stale, [101,101] ETHUSDT, [96,101] straddling, [102,102] without bids,
// [102,103], [104,106]. Worked out by hand: [96,101] (last becomes 101), [102,103] (103),
// [104,106] (106) remain; true.
TEST_CASE("checkEvents - mixed batch keeps exactly the applicable events") {
    auto noBids = ev(102, 102);
    noBids.b.reset();
    Batch batch{ev(90, 95), ev(101, 101, "ETHUSDT"), ev(96, 101), noBids, ev(102, 103), ev(104, 106)};
    CHECK(checkEvents(batch, 100, "BTCUSDT"));
    CHECK(ids(batch) == IdList{{96, 101}, {102, 103}, {104, 106}});
}

}
