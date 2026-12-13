// Live Binance smoke tests (assignment section 13, optional; needs network access).
//
// Linked with the real connector (src/Connector.cpp), so Book() talks to the public Binance
// production endpoints: REST depth snapshots and the diff-depth WebSocket stream (market data
// only, no API key). Built always; registered with CTest only when configured with
// -DCLOB_LIVE_TESTS=ON (label "live"). Run with
//     ctest --test-dir <build> -L live --output-on-failure
// or directly: <build>/tests/clob_test_live
//
// Market data changes all the time, so these tests assert invariants only, never prices or
// quantities: the book syncs from a snapshot, its update ID advances, every price and quantity is
// positive, bids are sorted best (highest) first and asks best (lowest) first, and the best bid
// is below the best ask.
#include "BookTestAccess.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <chrono>
#include <string>

using namespace clobtest;

namespace {

constexpr std::chrono::seconds kLiveTimeout{30};

// Checks the invariants above on a consistent copy of a book.
void checkInvariants(const BookState& state) {
    CHECK(state.lastUpdateID > 0);
    REQUIRE_FALSE(state.bids.empty());
    REQUIRE_FALSE(state.asks.empty());
    int nonPositive = 0;
    int misordered = 0;
    for (const auto* side : {&state.bids, &state.asks}) {
        for (std::size_t i = 0; i < side->size(); ++i) {
            const price p{(*side)[i].first};
            const quantity q{(*side)[i].second};
            nonPositive += !(p > price{0}) || !(q > quantity{0});
            if (i > 0) {
                const price previous{(*side)[i - 1].first};
                misordered += side == &state.bids ? !(previous > p) : !(previous < p);
            }
        }
    }
    CHECK(nonPositive == 0);
    CHECK(misordered == 0);
    CHECK(price{state.bids.front().first} < price{state.asks.front().first});
}

// Waits until the symbol's update ID has moved past `from`; fails if its worker gave up.
void checkAdvances(Book& book, const std::string& symbol, std::int64_t from) {
    CHECK_MESSAGE(waitUntil([&] { return BookTestAccess::lastUpdateID(book, symbol) > from; }, kLiveTimeout),
                  symbol << " received no update for " << kLiveTimeout.count() << " s");
    CHECK_FALSE(BookTestAccess::terminated(book, symbol));
}

}

TEST_SUITE("live") {

// What: BTCUSDT is added from a real snapshot, then follows the real stream: the update ID
// advances, the book keeps the invariants, it prints in the documented format, and removing it
// works.
// How: add; check the invariants on the synced book; wait (up to 30 s) for the ID to advance;
// check the invariants again; print and parse the book; remove.
TEST_CASE("Live - BTCUSDT syncs from a snapshot and follows the stream") {
    CoutCapture out;
    Book book;
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    const auto synced = BookTestAccess::state(book, "BTCUSDT");
    checkInvariants(synced);
    checkAdvances(book, "BTCUSDT", synced.lastUpdateID);
    const auto later = BookTestAccess::state(book, "BTCUSDT");
    checkInvariants(later);

    book.printSymbolTree("BTCUSDT");
    const auto printed = parsePrintedBooks(out.str());
    REQUIRE(printed.size() == 1);
    CHECK(printed[0].symbol == "BTCUSDT");
    CHECK(printed[0].lastUpdateID >= later.lastUpdateID);
    checkInvariants(BookState{printed[0].bids, printed[0].asks, printed[0].lastUpdateID});
    CHECK(book.removeSymbol("BTCUSDT") == OK);
}

// What: two real symbols are followed at the same time, each with its own stream and worker.
// How: add BTCUSDT and ETHUSDT; both IDs advance; both books keep the invariants; the watchlist
// lists both; the Book's destructor releases them.
TEST_CASE("Live - BTCUSDT and ETHUSDT are followed at the same time") {
    CoutCapture out;
    Book book;
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    REQUIRE(book.addSymbol("ETHUSDT") == OK);
    for (const std::string symbol : {"BTCUSDT", "ETHUSDT"}) {
        CAPTURE(symbol);
        const auto synced = BookTestAccess::state(book, symbol);
        checkAdvances(book, symbol, synced.lastUpdateID);
        checkInvariants(BookTestAccess::state(book, symbol));
    }
    book.printSymbols();
    CHECK((out.str() == "BTCUSDT\nETHUSDT\n\n" || out.str() == "ETHUSDT\nBTCUSDT\n\n"));
}

// What: the depth limit reaches Binance: a snapshot requested with the default limit (100) has at
// most 100 levels per side; one requested with limit 5000 has more than 100 (BTCUSDT's book is
// always far deeper than that) and at most 5000. Level counts only, no prices or quantities.
// How: through the real connector, request a BTCUSDT snapshot before setting a limit, then one
// after setDepthLimit(5000), and count the levels; the limit is set back to 100 afterwards.
TEST_CASE("Live - the depth limit is sent with the snapshot request") {
    auto& connector = defaultConnector();
    struct RestoreDefault {
        MarketDataConnector& connector;
        ~RestoreDefault() { connector.setDepthLimit(100); }
    } restore{connector};
    const auto byDefault = connector.getDepthSnapshot("BTCUSDT");
    connector.setDepthLimit(5000);
    const auto deep = connector.getDepthSnapshot("BTCUSDT");
    REQUIRE(byDefault.bids.has_value());
    REQUIRE(byDefault.asks.has_value());
    REQUIRE(deep.bids.has_value());
    REQUIRE(deep.asks.has_value());
    MESSAGE("levels per side: default " << byDefault.bids->size() << "/" << byDefault.asks->size()
                                        << ", limit 5000 " << deep.bids->size() << "/" << deep.asks->size());
    CHECK(byDefault.bids->size() <= 100);
    CHECK(byDefault.asks->size() <= 100);
    CHECK(deep.bids->size() > 100);
    CHECK(deep.asks->size() > 100);
    CHECK(deep.bids->size() <= 5000);
    CHECK(deep.asks->size() <= 5000);
}

// What: a symbol Binance does not list is rejected as UNKNOWN_SYMBOL (REST error -1121) and leaves
// nothing behind.
// How: add a made-up symbol; check the status and that the watchlist stays empty.
TEST_CASE("Live - an unknown symbol is rejected") {
    Book book;
    CHECK(book.addSymbol("NOTAREALSYMBOL") == UNKNOWN_SYMBOL);
    CHECK(BookTestAccess::size(book) == 0);
}

}
