// Unit tests of book_internal::updateTree (src/Book.cpp) for both trees: BidTree (best = highest
// price first) and AskTree (best = lowest price first). Rows are [price, quantity] decimal
// strings; the quantity is absolute and 0 removes the level. Expected books are written out by
// hand in canonical decimal form (see TestHelpers.h).
#include "BookInternal.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <optional>
#include <stdexcept>
#include <string>

using namespace clobtest;
using book_internal::updateTree;

namespace {

// A tree with the given rows already applied (helper rows are always valid).
template <class Tree> Tree treeWith(const Levels& rows) {
    Tree tree;
    for (const auto& row : rows) tree[price{row.at(0)}] = quantity{row.at(1)};
    return tree;
}

}

TEST_SUITE("unit") {

// What: no update array (nullopt) and an empty array change nothing.
// How: apply both to a bid tree and an ask tree holding one level each; contents unchanged.
TEST_CASE("updateTree - absent or empty updates change nothing") {
    auto bids = treeWith<BidTree>({{"100", "1"}});
    auto asks = treeWith<AskTree>({{"101", "2"}});
    updateTree(bids, std::nullopt);
    updateTree(bids, Levels{});
    updateTree(asks, std::nullopt);
    updateTree(asks, Levels{});
    CHECK(levelsOf(bids) == LevelList{{"100", "1"}});
    CHECK(levelsOf(asks) == LevelList{{"101", "2"}});
}

// What: new levels are inserted and each side iterates best first.
// How: apply rows 100/1, 102/2, 101/3 to empty trees; bids read 102, 101, 100 and asks read
// 100, 101, 102.
TEST_CASE("updateTree - inserts levels in best-first order on each side") {
    const Levels rows{{"100", "1"}, {"102", "2"}, {"101", "3"}};
    BidTree bids;
    AskTree asks;
    updateTree(bids, rows);
    updateTree(asks, rows);
    CHECK(levelsOf(bids) == LevelList{{"102", "2"}, {"101", "3"}, {"100", "1"}});
    CHECK(levelsOf(asks) == LevelList{{"100", "1"}, {"101", "3"}, {"102", "2"}});
}

// What: a row for an existing price replaces its quantity (absolute value, not a delta).
// How: trees with 100/1; apply 100/2.5; expect 2.5 (not 3.5) on both sides.
TEST_CASE("updateTree - quantity replaces the previous quantity") {
    auto bids = treeWith<BidTree>({{"100", "1"}});
    auto asks = treeWith<AskTree>({{"100", "1"}});
    updateTree(bids, Levels{{"100", "2.5"}});
    updateTree(asks, Levels{{"100", "2.5"}});
    CHECK(levelsOf(bids) == LevelList{{"100", "2.5"}});
    CHECK(levelsOf(asks) == LevelList{{"100", "2.5"}});
}

// What: a zero quantity removes the level (in any zero spelling); removing a level that is not in
// the book is a no-op, as Binance documents it can happen.
// How: trees with 100/1 and 101/2; apply 100/"0" and 105/"0.00000000"; only 101/2 remains.
TEST_CASE("updateTree - zero quantity removes a level and removing an absent level is a no-op") {
    const Levels start{{"100", "1"}, {"101", "2"}};
    const Levels rows{{"100", "0"}, {"105", "0.00000000"}};
    auto bids = treeWith<BidTree>(start);
    auto asks = treeWith<AskTree>(start);
    updateTree(bids, rows);
    updateTree(asks, rows);
    CHECK(levelsOf(bids) == LevelList{{"101", "2"}});
    CHECK(levelsOf(asks) == LevelList{{"101", "2"}});
}

// What: prices that are numerically equal but written differently address the same level, and
// stored numbers are canonical.
// How: apply 100.10/1, then 100.1/2, then 100.10000000/1.50000000; one level 100.1 with 1.5.
TEST_CASE("updateTree - equal prices written differently address one level") {
    BidTree bids;
    AskTree asks;
    for (const auto& row : Levels{{"100.10", "1"}, {"100.1", "2"}, {"100.10000000", "1.50000000"}}) {
        updateTree(bids, Levels{row});
        updateTree(asks, Levels{row});
    }
    CHECK(levelsOf(bids) == LevelList{{"100.1", "1.5"}});
    CHECK(levelsOf(asks) == LevelList{{"100.1", "1.5"}});
}

// What: rows are applied in order, so within one update the last row for a price wins, and a
// level inserted and removed in the same update is gone.
// How: rows 100/1, 100/2, 101/5, 101/0; expect only 100/2 on both sides.
TEST_CASE("updateTree - later row for the same price wins within one update") {
    const Levels rows{{"100", "1"}, {"100", "2"}, {"101", "5"}, {"101", "0"}};
    BidTree bids;
    AskTree asks;
    updateTree(bids, rows);
    updateTree(asks, rows);
    CHECK(levelsOf(bids) == LevelList{{"100", "2"}});
    CHECK(levelsOf(asks) == LevelList{{"100", "2"}});
}

// What: prices and quantities keep their full decimal precision.
// How: apply 0.00000001/99999999.99999999 and 123456789.12345678/0.00000001; read them back
// exactly (bids: higher price first).
TEST_CASE("updateTree - full decimal precision is kept") {
    BidTree bids;
    updateTree(bids, Levels{{"0.00000001", "99999999.99999999"}, {"123456789.12345678", "0.00000001"}});
    CHECK(levelsOf(bids) == LevelList{{"123456789.12345678", "0.00000001"},
                                      {"0.00000001", "99999999.99999999"}});
}

// What: a row that does not have exactly two fields is rejected with std::runtime_error.
// How: rows with 0, 1 and 3 fields, each applied alone to a tree with 100/1; each throws and the
// tree is unchanged.
TEST_CASE("updateTree - rows without exactly two fields are rejected") {
    for (const auto& row : Levels{{}, {"100"}, {"100", "1", "2"}}) {
        CAPTURE(row.size());
        auto bids = treeWith<BidTree>({{"100", "1"}});
        auto asks = treeWith<AskTree>({{"100", "1"}});
        CHECK_THROWS_AS(updateTree(bids, Levels{row}), std::runtime_error);
        CHECK_THROWS_AS(updateTree(asks, Levels{row}), std::runtime_error);
        CHECK(levelsOf(bids) == LevelList{{"100", "1"}});
        CHECK(levelsOf(asks) == LevelList{{"100", "1"}});
    }
}

// What: non-numeric prices or quantities are rejected (Decimal throws std::invalid_argument).
// How: rows with "abc", "", "1.2.3", "12a", " 1" as price and "x" as quantity, each applied alone
// to a tree with 100/1; each throws std::invalid_argument and the tree is unchanged.
TEST_CASE("updateTree - non-numeric text is rejected") {
    const Levels rows{{"abc", "1"}, {"", "1"}, {"1.2.3", "1"}, {"12a", "1"}, {" 1", "1"}, {"100", "x"}};
    for (const auto& row : rows) {
        CAPTURE(row[0]);
        CAPTURE(row[1]);
        auto bids = treeWith<BidTree>({{"100", "1"}});
        auto asks = treeWith<AskTree>({{"100", "1"}});
        CHECK_THROWS_AS(updateTree(bids, Levels{row}), std::invalid_argument);
        CHECK_THROWS_AS(updateTree(asks, Levels{row}), std::invalid_argument);
        CHECK(levelsOf(bids) == LevelList{{"100", "1"}});
        CHECK(levelsOf(asks) == LevelList{{"100", "1"}});
    }
}

// What: a zero or negative price and a negative quantity are rejected with std::runtime_error.
// How: rows 0/1, 0.00000000/1, -1/1 and 100/-1, each applied alone to a tree with 100/1; each
// throws and the tree is unchanged.
TEST_CASE("updateTree - non-positive prices and negative quantities are rejected") {
    const Levels rows{{"0", "1"}, {"0.00000000", "1"}, {"-1", "1"}, {"100", "-1"}};
    for (const auto& row : rows) {
        CAPTURE(row[0]);
        CAPTURE(row[1]);
        auto bids = treeWith<BidTree>({{"100", "1"}});
        auto asks = treeWith<AskTree>({{"100", "1"}});
        CHECK_THROWS_AS(updateTree(bids, Levels{row}), std::runtime_error);
        CHECK_THROWS_AS(updateTree(asks, Levels{row}), std::runtime_error);
        CHECK(levelsOf(bids) == LevelList{{"100", "1"}});
        CHECK(levelsOf(asks) == LevelList{{"100", "1"}});
    }
}

// What: updateTree is not atomic: rows before a rejected row stay applied, rows after it are not.
// Characterizes the current design; its callers compensate (applySnapshot fills temporary trees,
// performUpdate marks the symbol terminated so the half-updated book is never printed).
// How: bid tree with 100/1; apply 101/1, 100/5, "bad"/1, 102/1; it throws, and the tree holds
// 101/1 and 100/5 but not 102.
TEST_CASE("updateTree - rows before a rejected row stay applied") {
    auto bids = treeWith<BidTree>({{"100", "1"}});
    CHECK_THROWS(updateTree(bids, Levels{{"101", "1"}, {"100", "5"}, {"bad", "1"}, {"102", "1"}}));
    CHECK(levelsOf(bids) == LevelList{{"101", "1"}, {"100", "5"}});
}

// What: lenient decimal spellings that Binance never sends are accepted by Decimal: exponent,
// leading '+', leading zeros, a missing integer part, and "-0" (which equals zero and removes).
// Characterizes the current design (no strict format check).
// How: ask tree with 101/1; apply 1e2/+5, .5/0010.50 and 101/-0; expect 0.5/10.5 and 100/5, and
// 101 removed.
TEST_CASE("updateTree - lenient decimal spellings are accepted (not sent by Binance)") {
    auto asks = treeWith<AskTree>({{"101", "1"}});
    updateTree(asks, Levels{{"1e2", "+5"}, {".5", "0010.50"}, {"101", "-0"}});
    CHECK(levelsOf(asks) == LevelList{{"0.5", "10.5"}, {"100", "5"}});
}

}
