#pragma once
#include "Stream.h"
#include <atomic>
#include <binance/common/decimal.hpp>
#include <binance/spot/rest_api/models/depth_response.hpp>
#include <cstdint>
#include <functional>
#include <stop_token>
#include <unordered_map>
#include <unordered_set>
#include <mutex>
#include <thread>

#define UNKNOWN_SYMBOL_CODE 1121

typedef binance::common::Decimal price;
typedef binance::common::Decimal quantity;

using Levels = std::vector<std::vector<std::string>>;
using BidTree = std::map< price, quantity, std::greater<price> >;
using AskTree = std::map< price, quantity, std::less<price> >;

#define OK 0
#define ADD_FAILED 1
#define UNKNOWN_SYMBOL 2
#define DUPLICATE 3
#define NOT_FOUND 4
#define CONNECTION_FAILED 5
#define CONNECTION_TIMEOUT 6

enum Status {
    GOOD,
    RECOVERY
};

struct SymbolStruct {
    std::string symbol_;
    BidTree bidTree_ = {};
    AskTree askTree_ = {};
    // std::mutex bidsMutex_ = {};
    // std::mutex asksMutex_ = {};
    std::mutex bookMutex_ = {};
    SymbolStream stream_;
    std::int64_t lastUpdateID = 0;
    std::jthread worker_;
    std::atomic_bool terminated{false};
    Status status_ = GOOD;

    SymbolStruct(std::string symbol, MarketDataConnector& connector = defaultConnector()) :
    symbol_(symbol), stream_(symbol, connector) {}
};

class Book {
    private:
        MarketDataConnector& connector_;
        std::unordered_map<std::string, struct SymbolStruct> symbols_;

        friend struct BookTestAccess;   // test seam: tests/support/BookTestAccess.h

        void start(SymbolStruct& symbolStruct);

        void updateSymbolTree(SymbolStruct& symbolStruct, std::stop_token stop);

        void performUpdate(SymbolStruct& symbolStruct, Batch& eventsBatch);

        void recoverSymbolTree(SymbolStruct& symbolStruct);

        void applySnapshot(SymbolStruct& symbolStruct, const rest_api::DepthResponse& snapshot);

        void printTrees(SymbolStruct& symbolStruct);


    public:
        Book();   // uses defaultConnector()
        explicit Book(MarketDataConnector& connector);

        int addSymbol(std::string symbol);

        int removeSymbol(std::string symbol);

        void printSymbolTree(std::string symbol);

        void printSymbols();

        ~Book();
};
