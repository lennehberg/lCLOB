#include "../include/Book.h"
#include "../include/BookInternal.h"
#include <binance/common/errors.hpp>
#include <binance/common/logger.hpp>
#include <binance/spot/rest_api/models/depth_response.hpp>
#include <binance/spot/websocket_streams/models/diff_book_depth_response.hpp>
#include <cstdint>
#include <exception>
#include <format>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include "../include/Timing.h"

namespace book_internal {
    template <typename... Args>
    void logMessage(common::LogLevel level, std::format_string<Args...> format,
                    Args&&... args) noexcept {
        if (!common::Logger::enabled(level)) return;

        try {
            common::Logger::log(level, std::format(format, std::forward<Args>(args)...));
        } catch (...) {
            // Logging must not interrupt book processing or cleanup.
        }
    }

    bool checkEvents(Batch& eventsBatch, std::int64_t lastCheckedID, std::string symbol) {
        for (auto it = eventsBatch.begin(); it != eventsBatch.end();) {
            if (it->s != symbol) {
                logMessage(common::LogLevel::Warn,
                           "{} event_discarded reason=wrong_or_missing_symbol U={} u={}",
                           symbol, it->u_uppercase.value_or(-1), it->u.value_or(-1));
                it = eventsBatch.erase(it);
                continue;
            }

            if (!it->u_uppercase || !it->u ||
                *it->u_uppercase > *it->u) {
                logMessage(common::LogLevel::Warn,
                           "{} event_discarded reason=invalid_update_ids U={} u={}",
                           symbol, it->u_uppercase.value_or(-1), it->u.value_or(-1));
                it = eventsBatch.erase(it);
                continue;
            }

            if (!it->a || !it->b) {
                logMessage(common::LogLevel::Warn,
                           "{} event_discarded reason=missing_depth_side U={} u={} bids_present={} asks_present={}",
                           symbol, *it->u_uppercase, *it->u, it->b.has_value(), it->a.has_value());
                it = eventsBatch.erase(it);
                continue;
            }

            const auto first = *it->u_uppercase;
            const auto last = *it->u;

            if (first < 0 || last < 0) {
                logMessage(common::LogLevel::Warn,
                           "{} event_discarded reason=negative_update_id U={} u={}",
                           symbol, first, last);
                it = eventsBatch.erase(it);
                continue;
            }

            if (last <= lastCheckedID) {
                logMessage(common::LogLevel::Debug,
                           "{} event_discarded reason=stale u={} checked_id={}",
                           symbol, last, lastCheckedID);
                it = eventsBatch.erase(it);
                continue;
            }

            if (first > lastCheckedID + 1) {
                logMessage(common::LogLevel::Warn,
                           "{} update_gap expected={} received=[{},{}]",
                           symbol, lastCheckedID + 1, first, last);
                return false;
            }

            lastCheckedID = last;
            ++it;
        }

        return true;
    }

    void updateTree(auto& tree, const std::optional<Levels>& updates) {
        if (updates) {
            for (const auto& level : *updates) {
                if (level.size() != 2) {
                    throw std::runtime_error("malformed price level");
                }

                price p{level.at(0)};
                quantity q{level.at(1)};

                if (p <= price{0} || q < quantity{0})
                    throw std::runtime_error("Invalid price or quantity");

                if (q == quantity{0}) {
                    tree.erase(p);
                } else {
                    tree[p] = q;
                }
            }
        }
    }

    void safeUpdateTree(auto& tree, const std::optional<Levels>& updates, std::mutex& treeMutex) {
        std::lock_guard lock(treeMutex);
        updateTree(tree, updates);
    }

    void printTree(auto& tree) {
        for (const auto& [price, quantity] : tree) {
            std::cout << "price: " + price.str() + " quantity: " + quantity.str() + "\n";
        }
        std::cout << "=============================" << std::endl;
    }

    template void updateTree(BidTree& tree, const std::optional<Levels>& updates);
    template void updateTree(AskTree& tree, const std::optional<Levels>& updates);
}

using namespace book_internal;

Book::Book() : Book(defaultConnector()) {}

Book::Book(MarketDataConnector& connector) : connector_(connector) {}

void Book::applySnapshot(SymbolStruct& symbolStruct, const rest_api::DepthResponse& snapshot) {
    const auto started = timing::Clock::now();

    if (!snapshot.last_update_id ||
        *snapshot.last_update_id < 0 ||
        !snapshot.bids ||
        !snapshot.asks) {
        throw std::runtime_error("Malformed snapshot");
    }

    BidTree tempBidTree = {};
    AskTree tempAskTree = {};

    updateTree(tempBidTree, snapshot.bids);
    updateTree(tempAskTree, snapshot.asks);

    {
        std::lock_guard lock(symbolStruct.bookMutex_);
        symbolStruct.bidTree_.swap(tempBidTree);
        symbolStruct.askTree_.swap(tempAskTree);
        symbolStruct.lastUpdateID = *snapshot.last_update_id;
    }

    if (common::Logger::enabled(common::LogLevel::Info)) {
        common::Logger::info(std::format(
            "{} snapshot_applied id={} bids={} asks={} elapsed_ms={:.3f}",
            symbolStruct.symbol_,
            *snapshot.last_update_id,
            snapshot.bids->size(),
            snapshot.asks->size(),
            timing::elapsedMS(started)
        ));
    }
}

void Book::updateSymbolTree(SymbolStruct& symbolStruct, std::stop_token stop) {
    Batch eventsBatch;
    try {
        int attemptedRecovery = 0;
        timing::Clock::time_point recoveryStarted;
        while(symbolStruct.stream_.safeSwapPending(eventsBatch, stop)) {
            if (!checkEvents(eventsBatch, symbolStruct.lastUpdateID, symbolStruct.symbol_)) {
                if (attemptedRecovery == 0) {
                    recoveryStarted = timing::Clock::now();
                }
                if (attemptedRecovery >= 3) {
                    throw std::runtime_error("too many recovery attempts");
                }
                ++attemptedRecovery;
                logMessage(common::LogLevel::Warn,
                           "{} recovery_attempt={}",
                           symbolStruct.symbol_, attemptedRecovery);
                recoverSymbolTree(symbolStruct);
            } else {
                performUpdate(symbolStruct, eventsBatch);

                if (attemptedRecovery > 0) {
                {
                        std::lock_guard lock(symbolStruct.bookMutex_);
                        symbolStruct.status_ = GOOD;
                    }
                    logMessage(common::LogLevel::Info,
                               "{} recovery_complete attempts={} last_id={} elapsed_ms={:.3f}",
                               symbolStruct.symbol_, attemptedRecovery,
                               symbolStruct.lastUpdateID, timing::elapsedMS(recoveryStarted));
                }

                attemptedRecovery = 0;
            }
        }
    }
    catch (const std::exception& e) {
        symbolStruct.terminated = true;
        logMessage(common::LogLevel::Error,
                   "{} worker_failed last_id={} error={}",
                   symbolStruct.symbol_, symbolStruct.lastUpdateID, e.what());
        std::cout << symbolStruct.symbol_ << " " << e.what() << " try adding back symbol." << std::endl;
        symbolStruct.stream_.stop();
    }
}

void Book::performUpdate(SymbolStruct& symbolStruct, Batch& eventsBatch) {
    const auto started = timing::Clock::now();
    const auto batchSize = eventsBatch.size();
    const auto previousID = symbolStruct.lastUpdateID;

    while (!eventsBatch.empty()) {
        const auto last = *eventsBatch[0].u;

        if (last > symbolStruct.lastUpdateID) {
            // update trees under lock
            std::lock_guard lock(symbolStruct.bookMutex_);
            try {
                updateTree(symbolStruct.bidTree_, eventsBatch[0].b);
                updateTree(symbolStruct.askTree_, eventsBatch[0].a);

                symbolStruct.lastUpdateID = last;
            }
            catch (...) {
                symbolStruct.terminated = true;
                throw;
            }
        }
        eventsBatch.pop_front();

    }

    if (common::Logger::enabled(common::LogLevel::Debug)) {
        const auto elapsed = timing::elapsedMS(started);
        const auto appliedAt = timing::unixMS();
        logMessage(common::LogLevel::Debug,
                   "{} batch_applied events={} previous_id={} "
                   "last_id={} elapsed_ms={:.3f} applied_ms={}",
                   symbolStruct.symbol_, batchSize, previousID,
                   symbolStruct.lastUpdateID, elapsed, appliedAt);
    }
}

void Book::recoverSymbolTree(SymbolStruct& symbolStruct) {

    {
        std::lock_guard lock(symbolStruct.bookMutex_);
        symbolStruct.status_ = RECOVERY;
    }

    const auto& recoverySnapshot = symbolStruct.stream_.getSnapshot();
    applySnapshot(symbolStruct, recoverySnapshot);
}

void Book::start(SymbolStruct& state) {
    const auto& snapshot = state.stream_.getSnapshot();
    applySnapshot(state, snapshot);

    state.worker_ = std::jthread([this, &state](std::stop_token stop) {
        updateSymbolTree(state, stop);
    });
}

int Book::addSymbol(std::string symbol) {
    bool inserted = false;
    try {
        auto [it, insert] = symbols_.try_emplace(symbol, symbol, connector_);
        inserted = insert;
        if (insert) start(it->second);
        else if (it->second.terminated) {
            removeSymbol(symbol);
            auto [it, insert] = symbols_.try_emplace(symbol, symbol, connector_);
            inserted = insert;
            if (insert) start(it->second);
        }
        else {
            return DUPLICATE;
        }
    }
    catch (const binance::common::BadRequestError& e) {
        logMessage(common::LogLevel::Error, "{} add_failed reason=bad_request error={}", symbol, e.what());
        if (inserted) symbols_.erase(symbol);
        return e.code() == -UNKNOWN_SYMBOL_CODE ? UNKNOWN_SYMBOL : ADD_FAILED;
    }
    catch (const binance::common::WebsocketTimeoutError& e) {
        logMessage(common::LogLevel::Error, "{} add_failed reason=connection_timeout error={}", symbol, e.what());
        if (inserted) symbols_.erase(symbol);
        return CONNECTION_TIMEOUT;
    }
    catch (const binance::common::WebsocketError& e) {
        logMessage(common::LogLevel::Error, "{} add_failed reason=connection_failed error={}", symbol, e.what());
        if (inserted) symbols_.erase(symbol);
        return CONNECTION_FAILED;
    }
    catch (const std::exception& e) {
        logMessage(common::LogLevel::Error, "{} add_failed error={}", symbol, e.what());
        if (inserted) symbols_.erase(symbol);
        return ADD_FAILED;
    }

    logMessage(common::LogLevel::Info, "{} symbol_added", symbol);
    return OK;
}

int Book::removeSymbol(std::string symbol) {
    auto it = symbols_.find(symbol);
    if (it == symbols_.end()) return NOT_FOUND;

    auto& worker = it->second.worker_;
    if (worker.joinable()) {
        worker.request_stop();
        worker.join();
    }

    symbols_.erase(it);
    logMessage(common::LogLevel::Info, "{} symbol_removed", symbol);
    return OK;
}

void Book::printTrees(SymbolStruct& symbolStruct) {
    // lock the tree struct for safe reading
    BidTree tempBidTree;
    AskTree tempAskTree;
    std::int64_t printedUpdateID;
    {
        std::lock_guard lock(symbolStruct.bookMutex_);
        if (symbolStruct.terminated) {
            std::cout << "symbol terminated" << std::endl;
            return;
        }
        if (symbolStruct.status_ == RECOVERY) {
            std::cout << symbolStruct.symbol_
                      << " is recovering. Try again shortly.\n";
            return;
        }
        tempBidTree = symbolStruct.bidTree_;
        tempAskTree = symbolStruct.askTree_;
        printedUpdateID = symbolStruct.lastUpdateID;
    }
    std::cout << symbolStruct.symbol_ + " trees (Last Update ID):" << printedUpdateID << std::endl;
    std::cout << "bids: " << std::endl;
    printTree(tempBidTree);
    std::cout << "asks: " << std::endl;
    printTree(tempAskTree);
}

void Book::printSymbolTree(std::string symbol) {
    auto it = symbols_.find(symbol);
    if (it == symbols_.end()) {
        std::cout << "Symbol " + symbol + " not in book." << std::endl;
        return;
    }

    printTrees(it->second);
}

void Book::printSymbols() {
    for (const auto& [symbol, state] : symbols_) {
        std::cout << symbol << "\n";
    }
    std::cout << std::endl;
}

Book::~Book() {
    while(!symbols_.empty()) {
        removeSymbol(symbols_.begin()->first);
    }
}
