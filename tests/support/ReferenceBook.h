#pragma once
// Independent model of a Binance local order book, used to compute expected results.
//
// Prices and quantities are fixed-point integers (value x 10^decimals). The model shares no
// code with Book, updateTree or binance::common::Decimal, so a bug there cannot hide itself
// in the expectation.
#include "TestHelpers.h"

#include <cstdint>
#include <functional>
#include <map>
#include <random>
#include <string>

namespace clobtest {

class ReferenceBook {
    public:
        explicit ReferenceBook(int priceDecimals = 2, int quantityDecimals = 8);

        // Replaces the book: no levels, the given update ID.
        void clear(std::int64_t lastUpdateId);
        // Sets a level's quantity; quantity 0 removes the level (absent levels are ignored).
        void setBid(std::int64_t priceUnits, std::int64_t quantityUnits);
        void setAsk(std::int64_t priceUnits, std::int64_t quantityUnits);
        void setLastUpdateId(std::int64_t id) { lastUpdateId_ = id; }
        std::int64_t lastUpdateId() const { return lastUpdateId_; }

        // Expected book in canonical decimal strings (see TestHelpers.h): bids best first.
        LevelList bids() const;
        LevelList asks() const;
        BookState state() const;

        // Binance-style rows (8 fractional digits, e.g. "100.10000000"), for building payloads.
        Levels rawBids() const;
        Levels rawAsks() const;

        std::string rawPrice(std::int64_t units) const { return binanceStyle(units, priceDecimals_); }
        std::string rawQuantity(std::int64_t units) const { return binanceStyle(units, quantityDecimals_); }

        // "12.30" style canonical text of units / 10^decimals: "12.3", "5", "0.001", "-1.5".
        static std::string canonical(std::int64_t units, int decimals);
        // Fixed 8 fractional digits (or `decimals` if larger), as Binance sends: "12.30000000".
        static std::string binanceStyle(std::int64_t units, int decimals);

        int priceDecimals() const { return priceDecimals_; }
        int quantityDecimals() const { return quantityDecimals_; }

    private:
        int priceDecimals_;
        int quantityDecimals_;
        std::map<std::int64_t, std::int64_t, std::greater<>> bids_;
        std::map<std::int64_t, std::int64_t> asks_;
        std::int64_t lastUpdateId_ = 0;
};

// Deterministic simulated exchange for one symbol: a contiguous stream of depth events and
// REST snapshots that match it. Bids stay below 100.00 and asks above it, so the book never
// crosses. Uses only the raw output of std::mt19937_64 (fully specified by the standard), so a
// seed gives the same sequence on every platform. Not thread-safe: guard it with a mutex when
// the event producer and a snapshot handler share it.
class ExchangeSimulator {
    public:
        ExchangeSimulator(std::string symbol, std::uint64_t seed,
                          std::int64_t lastUpdateId = 1'000, int initialLevelsPerSide = 10);

        // The current exchange book as a REST snapshot (lastUpdateId = lastUpdateId()).
        DepthSnapshot snapshot() const;
        // Advances the exchange by one event covering 1-3 update IDs (U = last + 1) that sets
        // or removes up to maxLevelsPerSide distinct levels per side, and returns it.
        DepthEvent next(int maxLevelsPerSide = 3);

        const ReferenceBook& book() const { return book_; }
        std::int64_t lastUpdateId() const { return book_.lastUpdateId(); }
        const std::string& symbol() const { return symbol_; }

    private:
        std::int64_t uniform(std::int64_t low, std::int64_t high);   // inclusive

        std::string symbol_;
        std::mt19937_64 engine_;
        ReferenceBook book_;
};

}
