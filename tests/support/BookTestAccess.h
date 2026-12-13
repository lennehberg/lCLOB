#pragma once
// Test access to Book's private parts, through the `friend struct BookTestAccess;` seam in
// Book.h. Prefer the public API; use this to call one private step directly (applySnapshot,
// performUpdate, ...) or to read a symbol's state without going through stdout.
//
// Threading: Book's methods are meant to be called from one control thread. Call these from
// the test's main thread (the control thread), never concurrently with addSymbol/removeSymbol.
#include "Book.h"
#include "TestHelpers.h"

#include <chrono>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <vector>

struct BookTestAccess {
    // ---- the watchlist ----
    static bool contains(Book& book, const std::string& symbol) {
        return book.symbols_.find(symbol) != book.symbols_.end();
    }
    static std::size_t size(Book& book) { return book.symbols_.size(); }
    static std::vector<std::string> symbols(Book& book) {
        std::vector<std::string> names;
        for (const auto& [name, state] : book.symbols_) names.push_back(name);
        return names;
    }
    // Throws std::out_of_range if the symbol is not watched.
    static SymbolStruct& symbolStruct(Book& book, const std::string& symbol) {
        return book.symbols_.at(symbol);
    }
    static bool workerStarted(Book& book, const std::string& symbol) {
        return book.symbols_.at(symbol).worker_.joinable();
    }
    // SymbolStruct::terminated: set when the symbol's worker gave up (see Book::updateSymbolTree).
    static bool terminated(Book& book, const std::string& symbol) {
        return book.symbols_.at(symbol).terminated.load();
    }
    // Waits (bounded) until the symbol's worker has terminated. The flag is set when the worker
    // starts handling its failure; it then prints its message and stops the stream, so wait for
    // those separately (CoutCapture::waitFor, the fake connection's unsubscribeCalls).
    static bool waitForTerminated(Book& book, const std::string& symbol,
                                  std::chrono::milliseconds timeout = clobtest::kDefaultTimeout) {
        auto& s = symbolStruct(book, symbol);
        return clobtest::waitUntil([&] { return s.terminated.load(); }, timeout);
    }

    // ---- state: copied under the symbol's bookMutex_, so bids/asks/ID are consistent ----
    static clobtest::BookState state(SymbolStruct& symbolStruct) {
        std::lock_guard lock(symbolStruct.bookMutex_);
        return clobtest::BookState{clobtest::levelsOf(symbolStruct.bidTree_),
                                   clobtest::levelsOf(symbolStruct.askTree_),
                                   symbolStruct.lastUpdateID};
    }
    static clobtest::BookState state(Book& book, const std::string& symbol) {
        return state(symbolStruct(book, symbol));
    }
    // Like state(), but only if the book mutex is free at this instant (try_lock), else nullopt.
    // The trees are copied under the mutex and converted after releasing it. For a probe thread
    // that samples one symbol's book as often as it can (it holds the SymbolStruct directly, so
    // it may run beside the control thread as long as the symbol is not removed meanwhile).
    static std::optional<clobtest::BookState> tryState(SymbolStruct& symbolStruct) {
        BidTree bids;
        AskTree asks;
        std::int64_t id = 0;
        {
            std::unique_lock lock(symbolStruct.bookMutex_, std::try_to_lock);
            if (!lock.owns_lock()) return std::nullopt;
            bids = symbolStruct.bidTree_;
            asks = symbolStruct.askTree_;
            id = symbolStruct.lastUpdateID;
        }
        return clobtest::BookState{clobtest::levelsOf(bids), clobtest::levelsOf(asks), id};
    }
    static std::int64_t lastUpdateID(Book& book, const std::string& symbol) {
        return state(book, symbol).lastUpdateID;
    }
    // Waits (bounded) until the symbol's lastUpdateID equals `expected`, i.e. until the worker
    // has processed everything up to that event.
    static bool waitForLastUpdateID(Book& book, const std::string& symbol, std::int64_t expected,
                                    std::chrono::milliseconds timeout = clobtest::kDefaultTimeout) {
        auto& s = symbolStruct(book, symbol);
        return clobtest::waitUntil([&] { return state(s).lastUpdateID == expected; }, timeout);
    }

    // ---- private steps, called directly ----
    static void applySnapshot(Book& book, SymbolStruct& symbolStruct,
                              const rest_api::DepthResponse& snapshot) {
        book.applySnapshot(symbolStruct, snapshot);
    }
    static void performUpdate(Book& book, SymbolStruct& symbolStruct, Batch& eventsBatch) {
        book.performUpdate(symbolStruct, eventsBatch);
    }
    static void recoverSymbolTree(Book& book, SymbolStruct& symbolStruct) {
        book.recoverSymbolTree(symbolStruct);
    }
    static void updateSymbolTree(Book& book, SymbolStruct& symbolStruct, std::stop_token stop) {
        book.updateSymbolTree(symbolStruct, stop);
    }
    static void printTrees(Book& book, SymbolStruct& symbolStruct) {
        book.printTrees(symbolStruct);
    }
};
