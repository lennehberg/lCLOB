#pragma once
// Scripted, thread-safe fake of the network boundary (include/Connector.h).
//
// It mirrors the binance-connector-cpp contract that SymbolStream relies on:
//  - The callback registered with onMessage() runs on the "I/O thread", which here is
//    whichever thread calls emit(). Deliveries on one connection are serialized.
//  - Payloads emitted after the subscription but before onMessage() registers a callback are
//    kept and delivered to it when it is registered.
//  - No message callback starts once unsubscribe() has returned, and unsubscribe() waits for
//    a callback that is running. unsubscribe() and disconnect() may be called repeatedly.
//  - A dropped connection is not a fake operation: the real connector reconnects and
//    resubscribes by itself, so a test models it by pausing emit() and resuming after an
//    update-ID gap (and possibly with repeated events, as around a renewal).
//  - REST snapshot requests are answered from per-symbol scripts (FIFO, then a fallback).
//
// Nothing here touches the network.
#include "Connector.h"

#include <binance/common/errors.hpp>
#include <binance/spot/rest_api/models/depth_response.hpp>
#include <binance/spot/websocket_streams/models/diff_book_depth_response.hpp>

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace clobtest {

using DepthEvent = binance::spot::websocket_streams::DiffBookDepthResponse;
using DepthSnapshot = binance::spot::rest_api::DepthResponse;

// ---- Errors, as binance-connector-cpp throws them --------------------------------------------
std::exception_ptr unknownSymbolError();                       // REST 400, code -1121 "Invalid symbol."
std::exception_ptr badRequestError(std::int64_t code, const std::string& msg);   // REST 400
std::exception_ptr restNetworkError();                         // NetworkError: no HTTP response
std::exception_ptr restTimeoutError();                         // RequestTimeoutError
std::exception_ptr restServerError();                          // ServerError: HTTP 503
std::exception_ptr restRateLimitError();                       // TooManyRequestsError: HTTP 429
std::exception_ptr wsNetworkError();                           // WebsocketNetworkError: DNS/TCP/TLS
std::exception_ptr wsTimeoutError();                           // WebsocketTimeoutError
std::exception_ptr wsHandshakeError();                         // WebsocketHandshakeError: HTTP 403
std::exception_ptr wsSubscriptionRejectedError();              // WebsocketResponseError
std::exception_ptr wsCancelledError();                         // WebsocketCancelledError

// What one fake connection has seen. Kept after the connection object is destroyed.
struct ConnectionRecord {
    int id = 0;
    std::string symbol;                    // from subscribeDiffDepth(); "" before that
    bool subscribed = false;               // subscribeDiffDepth() succeeded
    bool messageCallback = false;          // onMessage() was called
    std::optional<std::chrono::milliseconds> waitSubscribedTimeout;
    bool waitSubscribedSucceeded = false;
    int unsubscribeCalls = 0;
    int disconnectCalls = 0;
    bool destroyed = false;                // the DepthStreamConnection object was destroyed
    std::size_t delivered = 0;             // payloads delivered to the message callback
    std::size_t buffered = 0;              // payloads waiting for onMessage()
    std::size_t dropped = 0;               // emits ignored: not subscribed / unsubscribed / destroyed

    // Subscribed and still able to deliver messages.
    bool live() const { return subscribed && unsubscribeCalls == 0 && !destroyed; }
};

class FakeConnector final : public MarketDataConnector {
    public:
        using SnapshotHandler = std::function<DepthSnapshot(const std::string& symbol)>;

        FakeConnector();
        ~FakeConnector() override;
        FakeConnector(const FakeConnector&) = delete;
        FakeConnector& operator=(const FakeConnector&) = delete;

        // ---- MarketDataConnector ----
        std::unique_ptr<DepthStreamConnection> connect() override;
        DepthSnapshot getDepthSnapshot(const std::string& symbol) override;
        // Only recorded (see depthLimit()): the fake's snapshots are scripted, whatever the limit.
        void setDepthLimit(int limit) override;

        // ---- WebSocket scripting ----
        // The next connect() call throws `error` (FIFO, one entry per call).
        void failNextConnect(std::exception_ptr error);
        // The next subscribeDiffDepth / waitSubscribed / disconnect for `symbol` throws `error`.
        void failNextSubscribe(const std::string& symbol, std::exception_ptr error);
        void failNextWaitSubscribed(const std::string& symbol, std::exception_ptr error);
        void failNextDisconnect(const std::string& symbol, std::exception_ptr error);
        // Runs inside waitSubscribed() after a successful subscription of `symbol`, i.e. inside
        // Book::addSymbol before the snapshot is requested. Emit events from it to model events
        // that arrive before the initial snapshot. Runs on every later subscription of the
        // symbol too, until replaced (pass an empty function to remove it).
        void onSubscribed(const std::string& symbol, std::function<void()> hook);

        // ---- REST scripting (FIFO per symbol) ----
        void queueSnapshot(const std::string& symbol, DepthSnapshot snapshot);
        void queueSnapshotError(const std::string& symbol, std::exception_ptr error);
        // Runs on the requesting thread (Book::addSymbol or the symbol's worker). It may emit
        // events (e.g. events that arrive during recovery) and may throw.
        void queueSnapshotHandler(const std::string& symbol, SnapshotHandler handler);
        // Answers requests once the symbol's queue is empty. Without one, such a request is
        // counted in unscriptedSnapshotRequests() and throws restNetworkError().
        void setSnapshotFallback(const std::string& symbol, SnapshotHandler handler);
        // While a symbol's gate is closed, getDepthSnapshot(symbol) is counted and then blocks
        // until the gate opens. A gate reopens by itself after a safety timeout (with a message
        // on stderr) so that a test that forgets it cannot hang forever.
        void closeSnapshotGate(const std::string& symbol);
        void openSnapshotGate(const std::string& symbol);

        // ---- Delivery: simulated connector I/O thread, callable from any thread ----
        // Delivers to the newest live connection of `symbol`. False if there is none (dropped).
        bool emit(const std::string& symbol, const DepthEvent& event);
        // Decodes `payload` like WebsocketStream<DiffBookDepthResponse> does and delivers it.
        // Undecodable payloads are dropped (false), as the connector logs and skips them.
        bool emitJson(const std::string& symbol, std::string_view payload);
        // Delivers to one specific connection, e.g. an old one of a removed symbol.
        bool emitToConnection(int connectionId, const DepthEvent& event);

        // ---- Observation ----
        int connectCalls() const;                        // attempts, failed ones included
        int openConnections() const;                     // created and not yet destroyed
        int liveSubscriptions() const;                   // ConnectionRecord::live()
        int liveSubscriptions(const std::string& symbol) const;
        int snapshotRequests(const std::string& symbol) const;
        int snapshotsInFlight(const std::string& symbol) const;
        int unscriptedSnapshotRequests() const;
        // Waits until getDepthSnapshot(symbol) has been called at least `count` times.
        bool waitForSnapshotRequests(const std::string& symbol, int count,
                                     std::chrono::milliseconds timeout) const;
        std::vector<ConnectionRecord> connections() const;
        std::optional<ConnectionRecord> newestConnection(const std::string& symbol) const;
        // The value of the last setDepthLimit() call, or nullopt if there was none (since reset()).
        std::optional<int> depthLimit() const;
        // Chronological call log, e.g. "depthLimit:5000", "connect#1", "subscribe#1:BTCUSDT",
        // "onMessage#1", "waitSubscribed#1:5000ms", "snapshot:BTCUSDT", "snapshot-returned:BTCUSDT",
        // "snapshot-threw:BTCUSDT", "unsubscribe#1", "disconnect#1", "destroy#1".
        // Failures add "connect-failed", "subscribe-failed#N", "waitSubscribed-failed#N",
        // "disconnect-failed#N".
        std::vector<std::string> log() const;
        // Index of the first log entry equal to `entry`, or -1.
        int logIndex(const std::string& entry) const;

        // Clears scripts, records and the log. Requires that no connection is open.
        void reset();

    private:
        struct Channel;
        class Connection;
        friend class Connection;

        struct SnapshotOutcome {
            std::optional<DepthSnapshot> snapshot;
            std::exception_ptr error;
            SnapshotHandler handler;
        };

        std::shared_ptr<Channel> channelById(int id) const;
        std::shared_ptr<Channel> newestLiveChannel(const std::string& symbol) const;
        std::shared_ptr<Channel> newestChannel(const std::string& symbol) const;
        bool deliver(const std::shared_ptr<Channel>& channel, const DepthEvent& event);
        void appendLog(std::string entry);       // requires mutex_

        // Called by Connection.
        void connectionSubscribe(const std::shared_ptr<Channel>& channel, const std::string& symbol);
        void connectionOnMessage(const std::shared_ptr<Channel>& channel,
                                 std::function<void(const DepthEvent&)> callback);
        void connectionWaitSubscribed(const std::shared_ptr<Channel>& channel,
                                      std::chrono::milliseconds timeout);
        void connectionUnsubscribe(const std::shared_ptr<Channel>& channel) noexcept;
        void connectionDisconnect(const std::shared_ptr<Channel>& channel);
        void connectionDestroyed(const std::shared_ptr<Channel>& channel) noexcept;

        mutable std::mutex mutex_;
        mutable std::condition_variable changed_;
        std::vector<std::shared_ptr<Channel>> channels_;
        int nextConnectionId_ = 1;
        int connectCalls_ = 0;
        int openConnections_ = 0;
        std::deque<std::exception_ptr> connectFailures_;
        std::map<std::string, std::deque<std::exception_ptr>> subscribeFailures_;
        std::map<std::string, std::deque<std::exception_ptr>> waitSubscribedFailures_;
        std::map<std::string, std::deque<std::exception_ptr>> disconnectFailures_;
        std::map<std::string, std::function<void()>> subscribedHooks_;
        std::map<std::string, std::deque<SnapshotOutcome>> snapshotQueues_;
        std::map<std::string, SnapshotHandler> snapshotFallbacks_;
        std::map<std::string, bool> gateClosed_;
        std::map<std::string, int> snapshotRequests_;
        std::map<std::string, int> snapshotsInFlight_;
        int unscriptedSnapshotRequests_ = 0;
        std::optional<int> depthLimit_;
        std::vector<std::string> log_;
};

// Opens a symbol's snapshot gate when it goes out of scope. A test that closes a gate declares
// one AFTER its Book, so that if an assertion fails while the gate is closed, the gate opens
// before the Book's destructor joins a worker blocked at it (instead of after the gate's safety
// timeout).
class OpenGateOnExit {
    public:
        OpenGateOnExit(FakeConnector& fake, std::string symbol) : fake_(fake), symbol_(std::move(symbol)) {}
        ~OpenGateOnExit() { fake_.openSnapshotGate(symbol_); }
        OpenGateOnExit(const OpenGateOnExit&) = delete;
        OpenGateOnExit& operator=(const OpenGateOnExit&) = delete;

    private:
        FakeConnector& fake_;
        std::string symbol_;
};

}
