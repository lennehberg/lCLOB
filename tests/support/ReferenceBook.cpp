#include "ReferenceBook.h"

#include <algorithm>
#include <set>
#include <stdexcept>

namespace clobtest {

namespace {
    std::int64_t pow10(int exponent) {
        std::int64_t value = 1;
        for (int i = 0; i < exponent; ++i) value *= 10;
        return value;
    }

    // Integer and (zero-padded) fractional digits of |units| / 10^decimals.
    std::pair<std::string, std::string> split(std::int64_t units, int decimals) {
        if (units < 0) units = -units;
        const std::int64_t scale = pow10(decimals);
        if (decimals == 0) return {std::to_string(units), ""};
        std::string fraction = std::to_string(units % scale);
        fraction.insert(0, static_cast<std::size_t>(decimals) - fraction.size(), '0');
        return {std::to_string(units / scale), fraction};
    }
}

ReferenceBook::ReferenceBook(int priceDecimals, int quantityDecimals) :
priceDecimals_(priceDecimals), quantityDecimals_(quantityDecimals) {}

void ReferenceBook::clear(std::int64_t lastUpdateId) {
    bids_.clear();
    asks_.clear();
    lastUpdateId_ = lastUpdateId;
}

void ReferenceBook::setBid(std::int64_t priceUnits, std::int64_t quantityUnits) {
    if (quantityUnits == 0) bids_.erase(priceUnits);
    else bids_[priceUnits] = quantityUnits;
}

void ReferenceBook::setAsk(std::int64_t priceUnits, std::int64_t quantityUnits) {
    if (quantityUnits == 0) asks_.erase(priceUnits);
    else asks_[priceUnits] = quantityUnits;
}

std::string ReferenceBook::canonical(std::int64_t units, int decimals) {
    auto [integer, fraction] = split(units, decimals);
    while (!fraction.empty() && fraction.back() == '0') fraction.pop_back();
    std::string text = integer + (fraction.empty() ? "" : "." + fraction);
    return (units < 0 && text != "0") ? "-" + text : text;
}

std::string ReferenceBook::binanceStyle(std::int64_t units, int decimals) {
    auto [integer, fraction] = split(units, decimals);
    const int digits = std::max(8, decimals);
    fraction.append(static_cast<std::size_t>(digits - decimals), '0');
    return (units < 0 ? "-" : "") + integer + "." + fraction;
}

LevelList ReferenceBook::bids() const {
    LevelList levels;
    for (const auto& [price, quantity] : bids_) {
        levels.emplace_back(canonical(price, priceDecimals_), canonical(quantity, quantityDecimals_));
    }
    return levels;
}

LevelList ReferenceBook::asks() const {
    LevelList levels;
    for (const auto& [price, quantity] : asks_) {
        levels.emplace_back(canonical(price, priceDecimals_), canonical(quantity, quantityDecimals_));
    }
    return levels;
}

BookState ReferenceBook::state() const { return BookState{bids(), asks(), lastUpdateId_}; }

Levels ReferenceBook::rawBids() const {
    Levels rows;
    for (const auto& [price, quantity] : bids_) rows.push_back({rawPrice(price), rawQuantity(quantity)});
    return rows;
}

Levels ReferenceBook::rawAsks() const {
    Levels rows;
    for (const auto& [price, quantity] : asks_) rows.push_back({rawPrice(price), rawQuantity(quantity)});
    return rows;
}

// ---- ExchangeSimulator --------------------------------------------------------------------------

namespace {
    // Prices in cents: bids in [90.00, 99.99], asks in [100.01, 109.99].
    constexpr std::int64_t kBidLow = 9'000, kBidHigh = 9'999;
    constexpr std::int64_t kAskLow = 10'001, kAskHigh = 10'999;
    // Quantities in units of 1e-8: 0.00000001 .. 5.
    constexpr std::int64_t kQuantityHigh = 500'000'000;
}

ExchangeSimulator::ExchangeSimulator(std::string symbol, std::uint64_t seed, std::int64_t lastUpdateId,
                                     int initialLevelsPerSide) :
symbol_(std::move(symbol)), engine_(seed), book_(2, 8) {
    book_.clear(lastUpdateId);
    for (int i = 0; i < initialLevelsPerSide; ++i) {
        book_.setBid(kBidHigh - i, uniform(1, kQuantityHigh));
        book_.setAsk(kAskLow + i, uniform(1, kQuantityHigh));
    }
}

std::int64_t ExchangeSimulator::uniform(std::int64_t low, std::int64_t high) {
    if (high < low) throw std::invalid_argument("uniform: empty range");
    const auto span = static_cast<std::uint64_t>(high - low) + 1;
    return low + static_cast<std::int64_t>(engine_() % span);
}

DepthSnapshot ExchangeSimulator::snapshot() const {
    return makeSnapshot(book_.lastUpdateId(), book_.rawBids(), book_.rawAsks());
}

DepthEvent ExchangeSimulator::next(int maxLevelsPerSide) {
    const std::int64_t first = book_.lastUpdateId() + 1;
    const std::int64_t last = first + uniform(0, 2);
    Levels bids, asks;
    auto side = [&](std::int64_t low, std::int64_t high, Levels& rows, bool isBid) {
        std::set<std::int64_t> used;
        const auto count = uniform(0, maxLevelsPerSide);
        for (std::int64_t i = 0; i < count; ++i) {
            const std::int64_t price = uniform(low, high);
            if (!used.insert(price).second) continue;   // one row per price, as Binance sends
            const std::int64_t quantity = uniform(0, 9) < 3 ? 0 : uniform(1, kQuantityHigh);
            rows.push_back({book_.rawPrice(price), book_.rawQuantity(quantity)});
            if (isBid) book_.setBid(price, quantity);
            else book_.setAsk(price, quantity);
        }
    };
    side(kBidLow, kBidHigh, bids, true);
    side(kAskLow, kAskHigh, asks, false);
    book_.setLastUpdateId(last);
    return makeEvent(first, last, std::move(bids), std::move(asks), symbol_);
}

}
