#pragma once
// Network boundary of the order book (test seam).
//
// These interfaces cover exactly the binance-connector-cpp calls SymbolStream makes, plus
// the depth limit of the snapshot requests (set at startup from the command line).
// The production implementation (src/Connector.cpp) forwards each call 1:1 to the
// connector, keeping the original call order and object lifetimes. The tests link a
// scripted fake instead (tests/support/FakeConnector.h), so they run offline.
#include <binance/spot/rest_api/models/depth_response.hpp>
#include <binance/spot/websocket_streams/models/diff_book_depth_response.hpp>
#include <chrono>
#include <functional>
#include <memory>
#include <string>

// One WebSocket connection carrying a single <symbol>@depth subscription.
// Destroying it releases the connection (like destroying the connector objects).
class DepthStreamConnection {
    public:
        virtual ~DepthStreamConnection() = default;

        // connection.diff_book_depth({.symbol = symbol})
        virtual void subscribeDiffDepth(const std::string& symbol) = 0;

        // stream.on_message(callback). Runs on the connector's I/O thread.
        virtual void onMessage(
            std::function<void(const binance::spot::websocket_streams::DiffBookDepthResponse&)> callback) = 0;

        // stream.wait_subscribed(timeout)
        virtual void waitSubscribed(std::chrono::milliseconds timeout) = 0;

        // stream.unsubscribe(): no callback starts once it returns.
        virtual void unsubscribe() noexcept = 0;

        // connection.disconnect()
        virtual void disconnect() = 0;
};

class MarketDataConnector {
    public:
        virtual ~MarketDataConnector() = default;

        // SpotWebsocketStreams::production({}).connect()
        virtual std::unique_ptr<DepthStreamConnection> connect() = 0;

        // SpotRestApi::production({}).depth({.symbol = symbol, .limit = <depth limit>}).data()
        virtual binance::spot::rest_api::DepthResponse getDepthSnapshot(const std::string& symbol) = 0;

        // Sets the depth limit: the price levels per side that getDepthSnapshot requests
        // (Binance's `limit`; 100 until set). Set it at startup, before any symbol is added:
        // it is not synchronized with requests in progress.
        virtual void setDepthLimit(int limit) = 0;
};

// Connector used when none is injected (Book(), SymbolStream(symbol)).
// The application links the Binance implementation (src/Connector.cpp);
// the offline test executables link a fake one instead.
MarketDataConnector& defaultConnector();
