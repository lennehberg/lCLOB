#pragma once
#include "Connector.h"
#include <binance/common/logger.hpp>
#include <binance/common/websocket_common.hpp>
#include <binance/common/websocket_streams.hpp>
#include <binance/spot/rest_api/models/depth_response.hpp>
#include <binance/spot/websocket_streams.hpp>
#include <binance/spot/websocket_streams/api.hpp>
#include <binance/spot/websocket_streams/models/diff_book_depth_response.hpp>
#include <binance/spot/websocket_streams/websocket_streams.hpp>
#include <binance/spot/rest_api.hpp>
#include <binance/common/logger.hpp>
#include <condition_variable>
#include <memory>
#include <stop_token>
#include <thread>
#include <string>
#include <deque>
#include <mutex>

using namespace binance;
using namespace binance::spot;
using namespace binance::spot::websocket_streams;
using Batch = std::deque<DiffBookDepthResponse>;

class SymbolStream {
    private:
        std::string symbol_;
        Batch pending_;
        MarketDataConnector& connector_;
        std::mutex pending_mutex_ = {};
        std::condition_variable_any pending_cv_ = {};
        // Owns the connector's client, connection and stream (see include/Connector.h).
        std::unique_ptr<DepthStreamConnection> connection_;

        int wait_sub_seconds = 5;

        void safeUpdatePending(const DiffBookDepthResponse& event);

    public:
        SymbolStream(std::string symbol, MarketDataConnector& connector = defaultConnector()) :
        symbol_(symbol),
        connector_(connector),
        connection_(connector_.connect()) {
            connection_->subscribeDiffDepth(symbol_);
            connection_->onMessage([this](const auto& event) {
                safeUpdatePending(event);
            });

            connection_->waitSubscribed(std::chrono::seconds{wait_sub_seconds});

        }

        rest_api::DepthResponse getSnapshot();

        bool safeSwapPending(Batch& batch, std::stop_token stop);

        void stop() noexcept {
            connection_->unsubscribe();

            try {
                connection_->disconnect();
            } catch (const std::exception& e) {
                std::fprintf(stderr, "Disconnect failed for %s: %s\n",
                             symbol_.c_str(), e.what());
            } catch (...) {
                std::fprintf(stderr, "Disconnect failed for %s\n",
                             symbol_.c_str());
            }
        }

        ~SymbolStream() {
            stop();
        }

};
