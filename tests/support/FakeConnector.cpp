#include "FakeConnector.h"
#include "TestHelpers.h"

#include <boost/json.hpp>

#include <iostream>
#include <stdexcept>
#include <utility>

namespace clobtest {

namespace bc = binance::common;

// ---- Errors -------------------------------------------------------------------------------------

std::exception_ptr unknownSymbolError() {
    return std::make_exception_ptr(bc::BadRequestError("Invalid symbol.", -1121));
}
std::exception_ptr badRequestError(std::int64_t code, const std::string& msg) {
    return std::make_exception_ptr(bc::BadRequestError(msg, code));
}
std::exception_ptr restNetworkError() {
    return std::make_exception_ptr(bc::NetworkError("Connection refused (fake)"));
}
std::exception_ptr restTimeoutError() {
    return std::make_exception_ptr(bc::RequestTimeoutError("Request timed out (fake)", true));
}
std::exception_ptr restServerError() {
    return std::make_exception_ptr(bc::ServerError("Server error: 503 (fake)", 503));
}
std::exception_ptr restRateLimitError() {
    return std::make_exception_ptr(bc::TooManyRequestsError("Too many requests (fake)", -1003));
}
std::exception_ptr wsNetworkError() {
    return std::make_exception_ptr(bc::WebsocketNetworkError("Connection refused (fake)"));
}
std::exception_ptr wsTimeoutError() {
    return std::make_exception_ptr(bc::WebsocketTimeoutError());
}
std::exception_ptr wsHandshakeError() {
    return std::make_exception_ptr(bc::WebsocketHandshakeError("Forbidden (fake)", 403));
}
std::exception_ptr wsSubscriptionRejectedError() {
    return std::make_exception_ptr(bc::WebsocketResponseError(2, "Invalid request (fake)", 400));
}
std::exception_ptr wsCancelledError() {
    return std::make_exception_ptr(bc::WebsocketCancelledError());
}

// ---- Channel: the shared state of one fake connection ------------------------------------------

struct FakeConnector::Channel {
    // Guarded by FakeConnector::mutex_.
    ConnectionRecord record;

    // Guarded by deliveryMutex, which is held while a callback runs, so deliveries are
    // serialized and (un)subscribing waits for a running callback.
    // Lock order: deliveryMutex before FakeConnector::mutex_, never the reverse.
    std::mutex deliveryMutex;
    bool messagesActive = false;
    std::function<void(const DepthEvent&)> messageCallback;
    std::deque<DepthEvent> pendingBeforeCallback;
};

// ---- Connection: the object SymbolStream owns ---------------------------------------------------

class FakeConnector::Connection final : public DepthStreamConnection {
    public:
        Connection(FakeConnector& owner, std::shared_ptr<Channel> channel) :
        owner_(owner), channel_(std::move(channel)) {}

        ~Connection() override { owner_.connectionDestroyed(channel_); }

        void subscribeDiffDepth(const std::string& symbol) override {
            owner_.connectionSubscribe(channel_, symbol);
        }
        void onMessage(std::function<void(const DepthEvent&)> callback) override {
            owner_.connectionOnMessage(channel_, std::move(callback));
        }
        void waitSubscribed(std::chrono::milliseconds timeout) override {
            owner_.connectionWaitSubscribed(channel_, timeout);
        }
        void unsubscribe() noexcept override { owner_.connectionUnsubscribe(channel_); }
        void disconnect() override { owner_.connectionDisconnect(channel_); }

    private:
        FakeConnector& owner_;
        std::shared_ptr<Channel> channel_;
};

// ---- FakeConnector --------------------------------------------------------------------------

FakeConnector::FakeConnector() = default;

FakeConnector::~FakeConnector() {
    std::lock_guard lock(mutex_);
    for (auto& [symbol, closed] : gateClosed_) closed = false;
    changed_.notify_all();
    if (openConnections_ != 0) {
        std::cerr << "[FakeConnector] destroyed with " << openConnections_
                  << " connection(s) still open: destroy the Book before its connector\n";
    }
}

void FakeConnector::appendLog(std::string entry) { log_.push_back(std::move(entry)); }

std::unique_ptr<DepthStreamConnection> FakeConnector::connect() {
    std::lock_guard lock(mutex_);
    ++connectCalls_;
    if (!connectFailures_.empty()) {
        auto error = connectFailures_.front();
        connectFailures_.pop_front();
        appendLog("connect-failed");
        std::rethrow_exception(error);
    }
    auto channel = std::make_shared<Channel>();
    channel->record.id = nextConnectionId_++;
    channels_.push_back(channel);
    ++openConnections_;
    appendLog("connect#" + std::to_string(channel->record.id));
    changed_.notify_all();
    return std::make_unique<Connection>(*this, channel);
}

void FakeConnector::connectionSubscribe(const std::shared_ptr<Channel>& channel, const std::string& symbol) {
    {
        std::lock_guard lock(mutex_);
        channel->record.symbol = symbol;
        appendLog("subscribe#" + std::to_string(channel->record.id) + ":" + symbol);
        auto& failures = subscribeFailures_[symbol];
        if (!failures.empty()) {
            auto error = failures.front();
            failures.pop_front();
            appendLog("subscribe-failed#" + std::to_string(channel->record.id));
            std::rethrow_exception(error);
        }
    }
    {
        std::lock_guard delivery(channel->deliveryMutex);
        channel->messagesActive = true;
    }
    std::lock_guard lock(mutex_);
    channel->record.subscribed = true;
    changed_.notify_all();
}

void FakeConnector::connectionOnMessage(const std::shared_ptr<Channel>& channel,
                                        std::function<void(const DepthEvent&)> callback) {
    std::size_t flushed = 0;
    {
        std::lock_guard delivery(channel->deliveryMutex);
        channel->messageCallback = std::move(callback);
        // Payloads that arrived before the first callback are delivered to it.
        while (channel->messagesActive && !channel->pendingBeforeCallback.empty()) {
            auto event = std::move(channel->pendingBeforeCallback.front());
            channel->pendingBeforeCallback.pop_front();
            channel->messageCallback(event);
            ++flushed;
        }
    }
    std::lock_guard lock(mutex_);
    channel->record.messageCallback = true;
    channel->record.delivered += flushed;
    channel->record.buffered = 0;
    appendLog("onMessage#" + std::to_string(channel->record.id));
}

void FakeConnector::connectionWaitSubscribed(const std::shared_ptr<Channel>& channel,
                                             std::chrono::milliseconds timeout) {
    std::function<void()> hook;
    {
        std::lock_guard lock(mutex_);
        channel->record.waitSubscribedTimeout = timeout;
        appendLog("waitSubscribed#" + std::to_string(channel->record.id) + ":" +
                  std::to_string(timeout.count()) + "ms");
        auto& failures = waitSubscribedFailures_[channel->record.symbol];
        if (!failures.empty()) {
            auto error = failures.front();
            failures.pop_front();
            appendLog("waitSubscribed-failed#" + std::to_string(channel->record.id));
            std::rethrow_exception(error);
        }
        channel->record.waitSubscribedSucceeded = true;
        auto it = subscribedHooks_.find(channel->record.symbol);
        if (it != subscribedHooks_.end()) hook = it->second;
    }
    if (hook) hook();
}

void FakeConnector::connectionUnsubscribe(const std::shared_ptr<Channel>& channel) noexcept {
    {
        std::lock_guard delivery(channel->deliveryMutex);   // waits for a running callback
        channel->messagesActive = false;
        channel->pendingBeforeCallback.clear();
    }
    std::lock_guard lock(mutex_);
    ++channel->record.unsubscribeCalls;
    channel->record.buffered = 0;
    appendLog("unsubscribe#" + std::to_string(channel->record.id));
    changed_.notify_all();
}

void FakeConnector::connectionDisconnect(const std::shared_ptr<Channel>& channel) {
    {
        std::lock_guard lock(mutex_);
        ++channel->record.disconnectCalls;
        appendLog("disconnect#" + std::to_string(channel->record.id));
        auto& failures = disconnectFailures_[channel->record.symbol];
        if (!failures.empty()) {
            auto error = failures.front();
            failures.pop_front();
            appendLog("disconnect-failed#" + std::to_string(channel->record.id));
            std::rethrow_exception(error);
        }
    }
    {
        // Like the connector: drops every subscription and callback of the connection.
        std::lock_guard delivery(channel->deliveryMutex);
        channel->messagesActive = false;
        channel->pendingBeforeCallback.clear();
    }
    std::lock_guard lock(mutex_);
    changed_.notify_all();
}

void FakeConnector::connectionDestroyed(const std::shared_ptr<Channel>& channel) noexcept {
    {
        // Like destroying the connector client: no callback starts afterwards, and a running
        // one is waited for.
        std::lock_guard delivery(channel->deliveryMutex);
        channel->messagesActive = false;
        channel->pendingBeforeCallback.clear();
    }
    std::lock_guard lock(mutex_);
    channel->record.destroyed = true;
    --openConnections_;
    appendLog("destroy#" + std::to_string(channel->record.id));
    changed_.notify_all();
}

// ---- Scripting ----------------------------------------------------------------------------------

void FakeConnector::failNextConnect(std::exception_ptr error) {
    std::lock_guard lock(mutex_);
    connectFailures_.push_back(std::move(error));
}
void FakeConnector::failNextSubscribe(const std::string& symbol, std::exception_ptr error) {
    std::lock_guard lock(mutex_);
    subscribeFailures_[symbol].push_back(std::move(error));
}
void FakeConnector::failNextWaitSubscribed(const std::string& symbol, std::exception_ptr error) {
    std::lock_guard lock(mutex_);
    waitSubscribedFailures_[symbol].push_back(std::move(error));
}
void FakeConnector::failNextDisconnect(const std::string& symbol, std::exception_ptr error) {
    std::lock_guard lock(mutex_);
    disconnectFailures_[symbol].push_back(std::move(error));
}
void FakeConnector::onSubscribed(const std::string& symbol, std::function<void()> hook) {
    std::lock_guard lock(mutex_);
    subscribedHooks_[symbol] = std::move(hook);
}

void FakeConnector::queueSnapshot(const std::string& symbol, DepthSnapshot snapshot) {
    std::lock_guard lock(mutex_);
    snapshotQueues_[symbol].push_back(SnapshotOutcome{std::move(snapshot), nullptr, nullptr});
}
void FakeConnector::queueSnapshotError(const std::string& symbol, std::exception_ptr error) {
    std::lock_guard lock(mutex_);
    snapshotQueues_[symbol].push_back(SnapshotOutcome{std::nullopt, std::move(error), nullptr});
}
void FakeConnector::queueSnapshotHandler(const std::string& symbol, SnapshotHandler handler) {
    std::lock_guard lock(mutex_);
    snapshotQueues_[symbol].push_back(SnapshotOutcome{std::nullopt, nullptr, std::move(handler)});
}
void FakeConnector::setSnapshotFallback(const std::string& symbol, SnapshotHandler handler) {
    std::lock_guard lock(mutex_);
    snapshotFallbacks_[symbol] = std::move(handler);
}
void FakeConnector::closeSnapshotGate(const std::string& symbol) {
    std::lock_guard lock(mutex_);
    gateClosed_[symbol] = true;
}
void FakeConnector::openSnapshotGate(const std::string& symbol) {
    std::lock_guard lock(mutex_);
    gateClosed_[symbol] = false;
    changed_.notify_all();
}

void FakeConnector::setDepthLimit(int limit) {
    std::lock_guard lock(mutex_);
    depthLimit_ = limit;
    appendLog("depthLimit:" + std::to_string(limit));
}

DepthSnapshot FakeConnector::getDepthSnapshot(const std::string& symbol) {
    SnapshotOutcome outcome;
    {
        std::unique_lock lock(mutex_);
        ++snapshotRequests_[symbol];
        ++snapshotsInFlight_[symbol];
        appendLog("snapshot:" + symbol);
        changed_.notify_all();

        const auto safety = scaled(std::chrono::seconds{30});
        if (!changed_.wait_for(lock, safety, [&] { return !gateClosed_[symbol]; })) {
            std::cerr << "[FakeConnector] snapshot gate for " << symbol << " was never opened; "
                      << "opening it after the safety timeout\n";
            gateClosed_[symbol] = false;
        }

        auto& queue = snapshotQueues_[symbol];
        if (!queue.empty()) {
            outcome = std::move(queue.front());
            queue.pop_front();
        } else if (auto it = snapshotFallbacks_.find(symbol); it != snapshotFallbacks_.end()) {
            outcome.handler = it->second;
        } else {
            ++unscriptedSnapshotRequests_;
            outcome.error = restNetworkError();
            std::cerr << "[FakeConnector] unscripted snapshot request for " << symbol << "\n";
        }
    }

    auto finish = [&](const char* how) {
        std::lock_guard lock(mutex_);
        --snapshotsInFlight_[symbol];
        appendLog(std::string(how) + symbol);
        changed_.notify_all();
    };
    try {
        DepthSnapshot result;
        if (outcome.error) std::rethrow_exception(outcome.error);
        if (outcome.handler) {
            result = outcome.handler(symbol);
        } else {
            result = std::move(*outcome.snapshot);
        }
        finish("snapshot-returned:");
        return result;
    } catch (...) {
        finish("snapshot-threw:");
        throw;
    }
}

// ---- Delivery -------------------------------------------------------------------------------

std::shared_ptr<FakeConnector::Channel> FakeConnector::channelById(int id) const {
    std::lock_guard lock(mutex_);
    for (const auto& channel : channels_) {
        if (channel->record.id == id) return channel;
    }
    return nullptr;
}

std::shared_ptr<FakeConnector::Channel> FakeConnector::newestLiveChannel(const std::string& symbol) const {
    std::lock_guard lock(mutex_);
    for (auto it = channels_.rbegin(); it != channels_.rend(); ++it) {
        if ((*it)->record.symbol == symbol && (*it)->record.live()) return *it;
    }
    return nullptr;
}

std::shared_ptr<FakeConnector::Channel> FakeConnector::newestChannel(const std::string& symbol) const {
    std::lock_guard lock(mutex_);
    for (auto it = channels_.rbegin(); it != channels_.rend(); ++it) {
        if ((*it)->record.symbol == symbol) return *it;
    }
    return nullptr;
}

bool FakeConnector::deliver(const std::shared_ptr<Channel>& channel, const DepthEvent& event) {
    std::unique_lock delivery(channel->deliveryMutex);
    if (!channel->messagesActive) {
        delivery.unlock();
        std::lock_guard lock(mutex_);
        ++channel->record.dropped;
        return false;
    }
    if (!channel->messageCallback) {
        channel->pendingBeforeCallback.push_back(event);
        const auto buffered = channel->pendingBeforeCallback.size();
        delivery.unlock();
        std::lock_guard lock(mutex_);
        channel->record.buffered = buffered;
        return true;
    }
    channel->messageCallback(event);
    delivery.unlock();
    std::lock_guard lock(mutex_);
    ++channel->record.delivered;
    return true;
}

bool FakeConnector::emit(const std::string& symbol, const DepthEvent& event) {
    if (auto channel = newestLiveChannel(symbol)) return deliver(channel, event);
    if (auto channel = newestChannel(symbol)) {
        std::lock_guard lock(mutex_);
        ++channel->record.dropped;
    }
    return false;
}

bool FakeConnector::emitJson(const std::string& symbol, std::string_view payload) {
    DepthEvent event;
    try {
        event = eventFromJson(payload);
    } catch (const std::exception& e) {
        std::cerr << "[FakeConnector] dropping undecodable payload (as the connector does): "
                  << e.what() << "\n";
        return false;
    }
    return emit(symbol, event);
}

bool FakeConnector::emitToConnection(int connectionId, const DepthEvent& event) {
    auto channel = channelById(connectionId);
    if (!channel) throw std::invalid_argument("no fake connection #" + std::to_string(connectionId));
    return deliver(channel, event);
}

// ---- Observation ----------------------------------------------------------------------------

std::optional<int> FakeConnector::depthLimit() const {
    std::lock_guard lock(mutex_);
    return depthLimit_;
}

int FakeConnector::connectCalls() const {
    std::lock_guard lock(mutex_);
    return connectCalls_;
}
int FakeConnector::openConnections() const {
    std::lock_guard lock(mutex_);
    return openConnections_;
}
int FakeConnector::liveSubscriptions() const {
    std::lock_guard lock(mutex_);
    int count = 0;
    for (const auto& channel : channels_) count += channel->record.live() ? 1 : 0;
    return count;
}
int FakeConnector::liveSubscriptions(const std::string& symbol) const {
    std::lock_guard lock(mutex_);
    int count = 0;
    for (const auto& channel : channels_) {
        count += (channel->record.symbol == symbol && channel->record.live()) ? 1 : 0;
    }
    return count;
}
int FakeConnector::snapshotRequests(const std::string& symbol) const {
    std::lock_guard lock(mutex_);
    auto it = snapshotRequests_.find(symbol);
    return it == snapshotRequests_.end() ? 0 : it->second;
}
int FakeConnector::snapshotsInFlight(const std::string& symbol) const {
    std::lock_guard lock(mutex_);
    auto it = snapshotsInFlight_.find(symbol);
    return it == snapshotsInFlight_.end() ? 0 : it->second;
}
int FakeConnector::unscriptedSnapshotRequests() const {
    std::lock_guard lock(mutex_);
    return unscriptedSnapshotRequests_;
}
bool FakeConnector::waitForSnapshotRequests(const std::string& symbol, int count,
                                            std::chrono::milliseconds timeout) const {
    std::unique_lock lock(mutex_);
    return changed_.wait_for(lock, scaled(timeout), [&] {
        auto it = snapshotRequests_.find(symbol);
        return it != snapshotRequests_.end() && it->second >= count;
    });
}
std::vector<ConnectionRecord> FakeConnector::connections() const {
    std::lock_guard lock(mutex_);
    std::vector<ConnectionRecord> records;
    for (const auto& channel : channels_) records.push_back(channel->record);
    return records;
}
std::optional<ConnectionRecord> FakeConnector::newestConnection(const std::string& symbol) const {
    std::lock_guard lock(mutex_);
    for (auto it = channels_.rbegin(); it != channels_.rend(); ++it) {
        if ((*it)->record.symbol == symbol) return (*it)->record;
    }
    return std::nullopt;
}
std::vector<std::string> FakeConnector::log() const {
    std::lock_guard lock(mutex_);
    return log_;
}
int FakeConnector::logIndex(const std::string& entry) const {
    std::lock_guard lock(mutex_);
    for (std::size_t i = 0; i < log_.size(); ++i) {
        if (log_[i] == entry) return static_cast<int>(i);
    }
    return -1;
}

void FakeConnector::reset() {
    std::lock_guard lock(mutex_);
    if (openConnections_ != 0) {
        throw std::logic_error("FakeConnector::reset() with open connections");
    }
    channels_.clear();
    nextConnectionId_ = 1;
    connectCalls_ = 0;
    connectFailures_.clear();
    subscribeFailures_.clear();
    waitSubscribedFailures_.clear();
    disconnectFailures_.clear();
    subscribedHooks_.clear();
    snapshotQueues_.clear();
    snapshotFallbacks_.clear();
    gateClosed_.clear();
    snapshotRequests_.clear();
    snapshotsInFlight_.clear();
    unscriptedSnapshotRequests_ = 0;
    depthLimit_.reset();
    log_.clear();
}

}
