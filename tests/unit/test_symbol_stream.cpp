// Unit tests of SymbolStream (include/Stream.h, src/Stream.cpp) and SymbolStruct (include/Book.h):
// the connector calls made on construction and destruction, the snapshot request, and the event
// queue between the connector's I/O thread (safeUpdatePending, via the message callback) and a
// symbol's worker (safeSwapPending). SymbolStream and SymbolStruct are constructed directly over
// a FakeConnector; no Book worker runs. In the threaded cases the test's main thread and one
// helper thread play the I/O thread and the worker.
#include "FakeConnector.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <atomic>
#include <chrono>
#include <exception>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace clobtest;
namespace bc = binance::common;

namespace {

const std::string kSym = "BTCUSDT";

using IdList = std::vector<std::int64_t>;

// u of each event in the batch, in order.
IdList finalIds(const Batch& batch) {
    IdList out;
    for (const auto& event : batch) out.push_back(event.u.value_or(-1));
    return out;
}

DepthEvent ev(std::int64_t id) { return makeEvent(id, id, {{"100", "1"}}, {}); }

}

TEST_SUITE("unit") {

// What: constructing a SymbolStream connects, subscribes to the symbol's depth stream, registers
// the message callback and waits up to 5 s for the subscription -- in that order.
// How: construct over a fake; compare the fake's exact call log; one live subscription.
TEST_CASE("SymbolStream - constructor connects subscribes registers and waits in order") {
    FakeConnector fake;
    SymbolStream stream(kSym, fake);
    CHECK(fake.log() == std::vector<std::string>{"connect#1", "subscribe#1:BTCUSDT", "onMessage#1",
                                                 "waitSubscribed#1:5000ms"});
    CHECK(fake.liveSubscriptions(kSym) == 1);
    CHECK(fake.newestConnection(kSym)->waitSubscribedTimeout == std::chrono::milliseconds{5000});
}

// What: when a connector step fails during construction, its exception escapes the constructor
// unchanged and the connection is released. stop() does not run for a half-constructed stream,
// so the connection is released by destruction alone, without unsubscribe/disconnect
// (characterizes the current design).
// How: script a failure at connect (network, timeout, handshake), at subscribe, and at
// waitSubscribed (timeout, rejected, cancelled); expect the exact exception type, no open
// connection, no live subscription, and no unsubscribe/disconnect calls.
TEST_CASE("SymbolStream - constructor failure propagates the connector error and releases the connection") {
    SUBCASE("connect: network error") {
        FakeConnector fake;
        fake.failNextConnect(wsNetworkError());
        CHECK_THROWS_AS(SymbolStream(kSym, fake), bc::WebsocketNetworkError);
        CHECK(fake.log() == std::vector<std::string>{"connect-failed"});
        CHECK(fake.openConnections() == 0);
    }
    SUBCASE("connect: timeout") {
        FakeConnector fake;
        fake.failNextConnect(wsTimeoutError());
        CHECK_THROWS_AS(SymbolStream(kSym, fake), bc::WebsocketTimeoutError);
        CHECK(fake.openConnections() == 0);
    }
    SUBCASE("connect: handshake rejected") {
        FakeConnector fake;
        fake.failNextConnect(wsHandshakeError());
        CHECK_THROWS_AS(SymbolStream(kSym, fake), bc::WebsocketHandshakeError);
        CHECK(fake.openConnections() == 0);
    }
    struct Later {
        const char* what;
        bool atSubscribe;
        std::exception_ptr error;
    };
    auto expectReleased = [](FakeConnector& fake) {
        CHECK(fake.openConnections() == 0);
        CHECK(fake.liveSubscriptions() == 0);
        const auto record = fake.newestConnection(kSym);
        REQUIRE(record.has_value());
        CHECK(record->destroyed);
        CHECK(record->unsubscribeCalls == 0);
        CHECK(record->disconnectCalls == 0);
    };
    SUBCASE("subscribe fails") {
        FakeConnector fake;
        fake.failNextSubscribe(kSym, wsNetworkError());
        CHECK_THROWS_AS(SymbolStream(kSym, fake), bc::WebsocketNetworkError);
        expectReleased(fake);
    }
    SUBCASE("waitSubscribed: timeout") {
        FakeConnector fake;
        fake.failNextWaitSubscribed(kSym, wsTimeoutError());
        CHECK_THROWS_AS(SymbolStream(kSym, fake), bc::WebsocketTimeoutError);
        expectReleased(fake);
    }
    SUBCASE("waitSubscribed: subscription rejected") {
        FakeConnector fake;
        fake.failNextWaitSubscribed(kSym, wsSubscriptionRejectedError());
        CHECK_THROWS_AS(SymbolStream(kSym, fake), bc::WebsocketResponseError);
        expectReleased(fake);
    }
    SUBCASE("waitSubscribed: cancelled") {
        FakeConnector fake;
        fake.failNextWaitSubscribed(kSym, wsCancelledError());
        CHECK_THROWS_AS(SymbolStream(kSym, fake), bc::WebsocketCancelledError);
        expectReleased(fake);
    }
}

// What: destroying a SymbolStream unsubscribes, then disconnects, then releases the connection;
// nothing is delivered afterwards.
// How: construct and destroy; check the log order and that a later emit is dropped.
TEST_CASE("SymbolStream - destructor unsubscribes then disconnects") {
    FakeConnector fake;
    { SymbolStream stream(kSym, fake); }
    CHECK(fake.log() == std::vector<std::string>{"connect#1", "subscribe#1:BTCUSDT", "onMessage#1",
                                                 "waitSubscribed#1:5000ms", "unsubscribe#1",
                                                 "disconnect#1", "destroy#1"});
    CHECK_FALSE(fake.emit(kSym, ev(1)));
    CHECK(fake.openConnections() == 0);
}

// What: stop() can run twice -- a failed worker calls it, then the destructor calls it again; the
// second call repeats unsubscribe and disconnect harmlessly (characterizes the current design).
// How: call stop(), check delivery stopped, destroy; the fake saw two unsubscribe and two
// disconnect calls, in order, and no error.
TEST_CASE("SymbolStream - stop followed by destruction stops the stream twice") {
    FakeConnector fake;
    {
        SymbolStream stream(kSym, fake);
        stream.stop();
        CHECK_FALSE(fake.emit(kSym, ev(1)));
    }
    const auto record = fake.newestConnection(kSym);
    REQUIRE(record.has_value());
    CHECK(record->unsubscribeCalls == 2);
    CHECK(record->disconnectCalls == 2);
    CHECK(record->destroyed);
    CHECK(fake.logIndex("unsubscribe#1") < fake.logIndex("disconnect#1"));
}

// What: an exception from disconnect() inside stop() is swallowed (stop() is noexcept), after
// the stream was already unsubscribed -- a connector error (std::exception) and, through stop()'s
// catch (...), anything else thrown.
// How: script one disconnect failure (each kind in its own subcase); stop() returns normally
// (std::terminate would end the test otherwise); unsubscribe came first; the destructor then
// completes and releases.
TEST_CASE("SymbolStream - disconnect failure in stop is swallowed") {
    FakeConnector fake;
    SUBCASE("connector error") { fake.failNextDisconnect(kSym, wsNetworkError()); }
    SUBCASE("non-standard exception") { fake.failNextDisconnect(kSym, std::make_exception_ptr(42)); }
    {
        SymbolStream stream(kSym, fake);
        stream.stop();
        CHECK(fake.logIndex("unsubscribe#1") >= 0);
        CHECK(fake.logIndex("unsubscribe#1") < fake.logIndex("disconnect-failed#1"));
    }
    CHECK(fake.openConnections() == 0);
    CHECK(fake.newestConnection(kSym)->destroyed);
}

// What: getSnapshot asks the connector for the stream's own symbol and returns the response
// unchanged (raw strings, not normalized).
// How: script snapshot 42 for ETHUSDT; the result has the same ID and rows; the log shows
// "snapshot:ETHUSDT".
TEST_CASE("SymbolStream - getSnapshot requests the stream symbol and returns the response") {
    FakeConnector fake;
    fake.queueSnapshot("ETHUSDT", makeSnapshot(42, {{"2000.10000000", "1.00000000"}}, {{"2000.20", "3"}}));
    SymbolStream stream("ETHUSDT", fake);
    const auto snapshot = stream.getSnapshot();
    CHECK(snapshot.last_update_id == std::optional<std::int64_t>(42));
    CHECK(snapshot.bids == std::optional<Levels>(Levels{{"2000.10000000", "1.00000000"}}));
    CHECK(snapshot.asks == std::optional<Levels>(Levels{{"2000.20", "3"}}));
    CHECK(fake.logIndex("waitSubscribed#1:5000ms") >= 0);
    CHECK(fake.logIndex("snapshot:ETHUSDT") > fake.logIndex("waitSubscribed#1:5000ms"));
    CHECK(fake.snapshotRequests("ETHUSDT") == 1);
}

// What: snapshot request errors reach the caller with their connector type and code.
// How: script -1121, a network error and a timeout; expect BadRequestError with code -1121,
// NetworkError and RequestTimeoutError.
TEST_CASE("SymbolStream - getSnapshot propagates connector errors") {
    FakeConnector fake;
    fake.queueSnapshotError(kSym, unknownSymbolError());
    fake.queueSnapshotError(kSym, restNetworkError());
    fake.queueSnapshotError(kSym, restTimeoutError());
    SymbolStream stream(kSym, fake);
    try {
        (void)stream.getSnapshot();
        FAIL("expected BadRequestError");
    } catch (const bc::BadRequestError& e) {
        CHECK(e.code() == std::optional<std::int64_t>(-1121));
    }
    CHECK_THROWS_AS((void)stream.getSnapshot(), bc::NetworkError);
    CHECK_THROWS_AS((void)stream.getSnapshot(), bc::RequestTimeoutError);
}

// What: delivered events are queued in arrival order and one swap hands all of them to the
// worker.
// How: emit events 1, 2, 3; swap into an empty batch; expect true and u = 1, 2, 3.
TEST_CASE("SymbolStream - swap returns all queued events in arrival order") {
    FakeConnector fake;
    SymbolStream stream(kSym, fake);
    for (int id = 1; id <= 3; ++id) REQUIRE(fake.emit(kSym, ev(id)));
    Batch batch;
    std::stop_source stop;
    CHECK(stream.safeSwapPending(batch, stop.get_token()));
    CHECK(finalIds(batch) == IdList{1, 2, 3});
}

// What: events that arrive while the constructor waits for the subscription (i.e. before any
// snapshot is taken) are queued too.
// How: emit events 1 and 2 from the fake's onSubscribed hook; after construction, one swap
// returns both.
TEST_CASE("SymbolStream - events arriving during construction are queued") {
    FakeConnector fake;
    fake.onSubscribed(kSym, [&] {
        fake.emit(kSym, ev(1));
        fake.emit(kSym, ev(2));
    });
    SymbolStream stream(kSym, fake);
    Batch batch;
    std::stop_source stop;
    CHECK(stream.safeSwapPending(batch, stop.get_token()));
    CHECK(finalIds(batch) == IdList{1, 2});
}

// What: a swap with a non-empty batch (events the worker kept after a gap) returns true at once
// and leaves the queue alone; the queued events come out on the next swap.
// How: queue events 1 and 2; swap with a batch holding event 99: still just 99; empty the batch
// and swap again: 1, 2.
TEST_CASE("SymbolStream - swap with a non-empty batch leaves the queue untouched") {
    FakeConnector fake;
    SymbolStream stream(kSym, fake);
    REQUIRE(fake.emit(kSym, ev(1)));
    REQUIRE(fake.emit(kSym, ev(2)));
    Batch batch{ev(99)};
    std::stop_source stop;
    CHECK(stream.safeSwapPending(batch, stop.get_token()));
    CHECK(finalIds(batch) == IdList{99});
    batch.clear();
    CHECK(stream.safeSwapPending(batch, stop.get_token()));
    CHECK(finalIds(batch) == IdList{1, 2});
}

// What: with a non-empty batch, a stop request makes the swap return false (the worker exits).
// How: request stop, swap with a batch holding event 5; expect false and the batch unchanged.
TEST_CASE("SymbolStream - swap with a non-empty batch reports a stop request") {
    FakeConnector fake;
    SymbolStream stream(kSym, fake);
    Batch batch{ev(5)};
    std::stop_source stop;
    stop.request_stop();
    CHECK_FALSE(stream.safeSwapPending(batch, stop.get_token()));
    CHECK(finalIds(batch) == IdList{5});
}

// What: with nothing queued, the swap blocks until the next event arrives, then returns it.
// How: a helper thread (the worker) swaps into an empty batch; check it stays blocked; the main
// thread (the I/O thread) emits event 7; the swap returns true with exactly event 7.
TEST_CASE("SymbolStream - swap waits for the next event") {
    FakeConnector fake;
    SymbolStream stream(kSym, fake);
    std::stop_source stop;
    Batch batch;
    std::atomic<bool> returned{false};
    bool result = false;
    std::thread worker([&] {
        result = stream.safeSwapPending(batch, stop.get_token());
        returned = true;
    });
    CHECK(staysFalseFor([&] { return returned.load(); }, std::chrono::milliseconds{50}));
    const bool delivered = fake.emit(kSym, ev(7));
    if (!delivered) stop.request_stop();   // the swap would otherwise wait forever
    runWithDeadline("swap returns after an event", kDefaultTimeout, [&] { worker.join(); });
    REQUIRE(delivered);
    CHECK(result);
    CHECK(finalIds(batch) == IdList{7});
}

// What: a stop request wakes a swap that is waiting for events; it returns false with an empty
// batch (this is how removeSymbol ends an idle worker).
// How: a helper thread swaps with nothing queued; check it is blocked; request stop; the thread
// must finish within the deadline with false and an empty batch.
TEST_CASE("SymbolStream - stop request wakes a waiting swap") {
    FakeConnector fake;
    SymbolStream stream(kSym, fake);
    std::stop_source stop;
    Batch batch;
    std::atomic<bool> returned{false};
    bool result = true;
    std::thread worker([&] {
        result = stream.safeSwapPending(batch, stop.get_token());
        returned = true;
    });
    CHECK(staysFalseFor([&] { return returned.load(); }, std::chrono::milliseconds{50}));
    stop.request_stop();
    runWithDeadline("swap returns after stop", kDefaultTimeout, [&] { worker.join(); });
    CHECK_FALSE(result);
    CHECK(batch.empty());
}

// What: a stop request made before the swap wins over queued events: the swap returns false and
// the events stay queued (characterizes the current design).
// How: queue event 1, request stop, swap into an empty batch: false and still empty; a swap with
// a fresh stop token then returns event 1.
TEST_CASE("SymbolStream - stop requested before the swap wins over queued events") {
    FakeConnector fake;
    SymbolStream stream(kSym, fake);
    REQUIRE(fake.emit(kSym, ev(1)));
    std::stop_source stopped;
    stopped.request_stop();
    Batch batch;
    CHECK_FALSE(stream.safeSwapPending(batch, stopped.get_token()));
    CHECK(batch.empty());
    std::stop_source fresh;
    CHECK(stream.safeSwapPending(batch, fresh.get_token()));
    CHECK(finalIds(batch) == IdList{1});
}

// What: under concurrency the queue loses, duplicates and reorders nothing.
// How: a producer thread (the I/O thread) emits events 1..5000 while the main thread (the
// worker) swaps repeatedly until it has 5000 events, under a deadline; the collected u values are
// exactly 1..5000 in order. (If the fake refused an emit, the producer requests a stop so that
// the consumer does not wait for an event that never comes; the test then fails on `rejected`.)
TEST_CASE("SymbolStream - concurrent producer and consumer lose nothing") {
    constexpr int kEvents = 5000;
    FakeConnector fake;
    SymbolStream stream(kSym, fake);
    std::atomic<int> rejected{0};
    std::stop_source stop;
    std::thread producer([&] {
        for (int id = 1; id <= kEvents; ++id) {
            if (!fake.emit(kSym, ev(id))) ++rejected;
        }
        if (rejected > 0) stop.request_stop();
    });
    IdList received;
    runWithDeadline("consumer collects every event", std::chrono::seconds{20}, [&] {
        while (static_cast<int>(received.size()) < kEvents) {
            Batch batch;
            if (!stream.safeSwapPending(batch, stop.get_token())) break;
            for (const auto& event : batch) received.push_back(*event.u);
        }
    });
    producer.join();
    CHECK(rejected == 0);
    REQUIRE(received.size() == static_cast<std::size_t>(kEvents));
    bool inOrder = true;
    for (int i = 0; i < kEvents; ++i) inOrder = inOrder && received[i] == i + 1;
    CHECK(inOrder);
}

// What: a new SymbolStruct is an empty, unsynced book that owns one live subscription, and
// destroying it releases the connection.
// How: construct one for ETHUSDT; check every field and the fake's subscription; destroy it and
// check the connection is gone.
TEST_CASE("SymbolStream - SymbolStruct starts empty and owns one subscription") {
    FakeConnector fake;
    {
        SymbolStruct symbol("ETHUSDT", fake);
        CHECK(symbol.symbol_ == "ETHUSDT");
        CHECK(symbol.bidTree_.empty());
        CHECK(symbol.askTree_.empty());
        CHECK(symbol.lastUpdateID == 0);
        CHECK_FALSE(symbol.worker_.joinable());
        CHECK_FALSE(symbol.terminated.load());
        CHECK(fake.liveSubscriptions("ETHUSDT") == 1);
    }
    CHECK(fake.openConnections() == 0);
    CHECK(fake.liveSubscriptions() == 0);
    CHECK(fake.newestConnection("ETHUSDT")->destroyed);
}

}
