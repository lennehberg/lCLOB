#include "../include/Stream.h"
#include <binance/common/config.hpp>
#include <binance/common/logger.hpp>
#include <binance/spot/rest_api.hpp>
#include <binance/spot/rest_api/market_api.hpp>
#include <binance/spot/rest_api/models/depth_response.hpp>
#include <binance/spot/websocket_streams/models/diff_book_depth_response.hpp>
#include <mutex>
#include <stop_token>
#include "../include/Timing.h"
#include <format>

void SymbolStream::safeUpdatePending(const DiffBookDepthResponse& event) {
    const auto receivedAt = timing::unixMS();
    std::size_t pendingSize;

    {
        std::lock_guard lock(pending_mutex_);
        pending_.push_back(event);
        pendingSize = pending_.size();
    }

    pending_cv_.notify_one();

    if (common::Logger::enabled(common::LogLevel::Debug)) {
        common::Logger::debug(std::format(
            "{} event_received U={} u={} received_ms={} "
            "exchange_ms={} pending={}",
            symbol_,
            event.u_uppercase.value_or(-1),
            event.u.value_or(-1),
            receivedAt,
            event.e_uppercase.value_or(-1),
            pendingSize
        ));
    }
}

bool SymbolStream::safeSwapPending(Batch& batch, std::stop_token stop) {
    if (!batch.empty()) return !stop.stop_requested();

    std::unique_lock lock(pending_mutex_);

    // wait for pending to unlock and be non-empty
    pending_cv_.wait(lock, stop, [this] {
        return !pending_.empty();
    });

    if (stop.stop_requested()) return false;

    pending_.swap(batch); // runs in O(1)
    return true;
}

rest_api::DepthResponse SymbolStream::getSnapshot() {
    const auto started = timing::Clock::now();

    auto snapshot = connector_.getDepthSnapshot(symbol_);

    if (common::Logger::enabled(common::LogLevel::Info)) {
        common::Logger::info(std::format(
            "{} snapshot_fetched id={} elapsed_ms={:.3f}",
            symbol_,
            snapshot.last_update_id.value_or(-1),
            timing::elapsedMS(started)
        ));
    }

    return snapshot;
}
