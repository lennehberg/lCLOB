// Destruction and cleanup (assignment section 11): removeSymbol and ~Book stop each worker, then
// unsubscribe, disconnect and release the symbol's connection, in every state the symbol can be
// in (idle, streaming, blocked in a resync snapshot, already terminated, failing disconnect).
#include "BookTestAccess.h"
#include "FakeConnector.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <thread>

using namespace clobtest;

namespace {

const std::string kSym = "BTCUSDT";

void addSynced(FakeConnector& fake, Book& book, const std::string& symbol = kSym) {
    fake.queueSnapshot(symbol, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(book.addSymbol(symbol) == OK);
}

}

TEST_SUITE("integration") {

// What: removeSymbol unsubscribes, disconnects and releases the symbol's stream, in that order;
// the symbol is gone and nothing is delivered afterwards. (That the worker is stopped and waited
// for is covered by the tests that remove a symbol while its worker is busy.)
// How: add, remove -> OK; check the fake's log order, the watchlist, and that an emit to the old
// connection is dropped.
TEST_CASE("Destruction - removeSymbol releases the stream in order") {
    FakeConnector fake;
    Book book(fake);
    addSynced(fake, book);
    CHECK(book.removeSymbol(kSym) == OK);
    CHECK_FALSE(BookTestAccess::contains(book, kSym));
    const auto unsubscribe = fake.logIndex("unsubscribe#1");
    const auto disconnect = fake.logIndex("disconnect#1");
    const auto destroy = fake.logIndex("destroy#1");
    CHECK(unsubscribe >= 0);
    CHECK(unsubscribe < disconnect);
    CHECK(disconnect < destroy);
    CHECK_FALSE(fake.emitToConnection(1, makeEvent(101, 101)));
    CHECK(fake.openConnections() == 0);
}

// What: destroying the Book removes every symbol: all workers stopped, all streams unsubscribed,
// disconnected and released, without hanging.
// How: three symbols; destroy the Book under a deadline; every connection record shows
// unsubscribe, disconnect and destruction, and nothing is open.
TEST_CASE("Destruction - destroying the Book releases every symbol") {
    FakeConnector fake;
    auto book = std::make_unique<Book>(fake);
    for (const std::string symbol : {"BTCUSDT", "ETHUSDT", "BNBUSDT"}) addSynced(fake, *book, symbol);
    runWithDeadline("Book destructor", kDefaultTimeout, [&] { book.reset(); });
    CHECK(fake.openConnections() == 0);
    CHECK(fake.liveSubscriptions() == 0);
    const auto records = fake.connections();
    REQUIRE(records.size() == 3);
    for (const auto& record : records) {
        CAPTURE(record.symbol);
        CHECK(record.unsubscribeCalls == 1);
        CHECK(record.disconnectCalls == 1);
        CHECK(record.destroyed);
    }
}

// What: the Book can be destroyed while the connector is still delivering events: the
// destructor completes and deliveries stop.
// How: an I/O thread emits consecutive events until an emit is refused; once the worker has
// applied some of them, destroy the Book under a deadline; the I/O thread then stops by itself.
// (The I/O thread is a jthread that also checks its stop token only so that a failed REQUIRE
// ends it instead of aborting the process; the join below does not request a stop.)
TEST_CASE("Destruction - destroying the Book while events are streaming") {
    FakeConnector fake;
    auto book = std::make_unique<Book>(fake);
    addSynced(fake, *book);
    std::atomic<bool> refused{false};
    std::jthread io([&](std::stop_token stop) {
        for (std::int64_t id = 101; id < 1'000'000 && !stop.stop_requested(); ++id) {
            if (!fake.emit(kSym, makeEvent(id, id, {{"100", std::to_string(id)}}, {}))) {
                refused = true;
                return;
            }
        }
    });
    REQUIRE(waitUntil([&] { return BookTestAccess::lastUpdateID(*book, kSym) > 200; }));
    runWithDeadline("Book destructor while streaming", kDefaultTimeout, [&] { book.reset(); });
    runWithDeadline("I/O thread notices the unsubscribe", kDefaultTimeout, [&] { io.join(); });
    CHECK(refused);
    CHECK(fake.openConnections() == 0);
}

// What: removing a symbol whose worker is blocked inside a resync snapshot request waits for that
// request to return (there is no cancellation), then completes and leaks nothing. The same holds
// for destroying the Book.
// How: sync at 100; close the fake's snapshot gate; send [105,105] so the worker blocks in its
// resync request. The main thread (the only caller of Book) removes the symbol / destroys the
// Book; a helper thread that only touches the fake checks the call is still blocked, then opens
// the gate. The call returns, the resync request returned (two snapshot answers in the fake's
// log -- the add's and the resync's -- and none in flight), and nothing is open.
TEST_CASE("Destruction - removal waits for an in-flight resync snapshot") {
    for (const bool destroyBook : {false, true}) {
        CAPTURE(destroyBook);
        FakeConnector fake;
        auto book = std::make_unique<Book>(fake);
        addSynced(fake, *book);
        OpenGateOnExit gate(fake, kSym);
        fake.closeSnapshotGate(kSym);
        fake.queueSnapshot(kSym, makeSnapshot(105, {{"100", "5"}}, {}));
        REQUIRE(fake.emit(kSym, makeEvent(105, 105)));
        REQUIRE(fake.waitForSnapshotRequests(kSym, 2, kDefaultTimeout));

        std::atomic<bool> started{false}, finished{false}, blockedWhileGateClosed{false};
        int removeStatus = -1;
        std::jthread gatekeeper([&] {
            waitUntil([&] { return started.load(); });
            blockedWhileGateClosed = staysFalseFor([&] { return finished.load(); }, std::chrono::milliseconds{100});
            fake.openSnapshotGate(kSym);
        });
        runWithDeadline("removal during a resync", kDefaultTimeout, [&] {
            started = true;
            if (destroyBook) {
                book.reset();
            } else {
                removeStatus = book->removeSymbol(kSym);
            }
            finished = true;
        });
        gatekeeper.join();
        CHECK(blockedWhileGateClosed);
        if (!destroyBook) CHECK(removeStatus == OK);
        const auto log = fake.log();
        CHECK(std::ranges::count(log, std::string("snapshot-returned:BTCUSDT")) == 2);
        CHECK(fake.snapshotsInFlight(kSym) == 0);
        CHECK(fake.openConnections() == 0);
        CHECK(fake.liveSubscriptions() == 0);
    }
}

// What: removing a terminated symbol works; its stream was already stopped by the failed worker,
// so stop() runs a second time (second unsubscribe and disconnect), harmlessly (characterizes the
// current design).
// How: terminate with a malformed event, wait for the stream to be stopped once, remove -> OK;
// the connection saw two unsubscribe and two disconnect calls and was released.
TEST_CASE("Destruction - removing a terminated symbol stops its stream again") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    addSynced(fake, book);
    REQUIRE(fake.emit(kSym, makeEvent(101, 101, {{"bad", "1"}}, {})));
    REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
    REQUIRE(waitUntil([&] { return fake.newestConnection(kSym)->disconnectCalls == 1; }));
    CHECK(book.removeSymbol(kSym) == OK);
    const auto record = fake.newestConnection(kSym);
    REQUIRE(record.has_value());
    CHECK(record->unsubscribeCalls == 2);
    CHECK(record->disconnectCalls == 2);
    CHECK(record->destroyed);
    CHECK(fake.openConnections() == 0);
}

// What: a disconnect() failure while removing a symbol does not fail the removal: the error is
// swallowed and the connection is still released.
// How: script a disconnect failure; remove -> OK; the symbol is gone and the connection destroyed.
TEST_CASE("Destruction - disconnect failure during removal is tolerated") {
    FakeConnector fake;
    Book book(fake);
    addSynced(fake, book);
    fake.failNextDisconnect(kSym, wsNetworkError());
    CHECK(book.removeSymbol(kSym) == OK);
    CHECK_FALSE(BookTestAccess::contains(book, kSym));
    CHECK(fake.logIndex("disconnect-failed#1") >= 0);
    CHECK(fake.newestConnection(kSym)->destroyed);
    CHECK(fake.openConnections() == 0);
}

// What: a Book that never watched anything is destroyed without touching the connector.
// How: construct and destroy; the fake's log is empty.
TEST_CASE("Destruction - empty Book is destroyed without connector calls") {
    FakeConnector fake;
    { Book book(fake); }
    CHECK(fake.log().empty());
    CHECK(fake.connectCalls() == 0);
}

// What: removing and adding a symbol again releases the old connection before the new one is made.
// How: add, remove, add; in the fake's log "destroy#1" comes before "connect#2".
TEST_CASE("Destruction - old connection is released before a re-add connects") {
    FakeConnector fake;
    Book book(fake);
    addSynced(fake, book);
    REQUIRE(book.removeSymbol(kSym) == OK);
    addSynced(fake, book);
    CHECK(fake.logIndex("destroy#1") >= 0);
    CHECK(fake.logIndex("destroy#1") < fake.logIndex("connect#2"));
    CHECK(fake.openConnections() == 1);
}

}
