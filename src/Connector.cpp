// Production MarketDataConnector: forwards 1:1 to binance-connector-cpp.
// This is the code SymbolStream used to run inline (see include/Connector.h).
#include "../include/Connector.h"
#include <binance/spot/rest_api.hpp>
#include <binance/spot/websocket_streams.hpp>
#include <utility>

using namespace binance;
using namespace binance::spot;
using namespace binance::spot::websocket_streams;

namespace {

    // Owns the connector objects SymbolStream used to hold, declared in the same order
    // (so they are also destroyed in the same order: stream, connection, client).
    class BinanceDepthStreamConnection final : public DepthStreamConnection {
        public:
            BinanceDepthStreamConnection() :
            client_(SpotWebsocketStreams::production({})),
            connection_(client_.connect()) {}

            void subscribeDiffDepth(const std::string& symbol) override {
                const DiffBookDepthParams params{.symbol = symbol};
                stream_ = connection_.diff_book_depth(params);
            }

            void onMessage(std::function<void(const DiffBookDepthResponse&)> callback) override {
                stream_.on_message(std::move(callback));
            }

            void waitSubscribed(std::chrono::milliseconds timeout) override {
                stream_.wait_subscribed(timeout);
            }

            void unsubscribe() noexcept override { stream_.unsubscribe(); }

            void disconnect() override { connection_.disconnect(); }

        private:
            SpotWebsocketStreams client_;
            WebsocketStreamsConnection connection_;
            common::WebsocketStream<DiffBookDepthResponse> stream_;
    };

    class BinanceConnector final : public MarketDataConnector {
        public:
            std::unique_ptr<DepthStreamConnection> connect() override {
                return std::make_unique<BinanceDepthStreamConnection>();
            }

            rest_api::DepthResponse getDepthSnapshot(const std::string& symbol) override {
                const auto client = SpotRestApi::production({});
                const rest_api::DepthParams params{.symbol = symbol, .limit = depthLimit_};
                const auto response = client.depth(params);
                return response.data();
            }

            void setDepthLimit(int limit) override { depthLimit_ = limit; }

        private:
            int depthLimit_ = 100;   // price levels per side in each snapshot (Binance's default)
    };

}

MarketDataConnector& defaultConnector() {
    static BinanceConnector connector;
    return connector;
}
