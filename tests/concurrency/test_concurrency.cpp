// Concurrency tests (assignment section 9).
//
// The threading model under test (Book.h, Stream.h):
//  - ONE control thread calls Book's public methods: main.cpp's CLI loop; here the test's main
//    thread, or a runWithDeadline thread while the main thread only waits for it. Calls to Book's
//    public methods from several control threads at once are not supported and not tested.
//  - Each watched symbol has a worker thread (Book::updateSymbolTree) that takes batches from its
//    stream's queue and applies them under the symbol's book mutex.
//  - The connector's I/O thread runs the stream's message callback (SymbolStream::
//    safeUpdatePending). Here an I/O thread is a test thread calling FakeConnector::emit.
//
// Interleavings are arranged with latches, atomics and the fake's snapshot gate. Every wait is
// bounded (waitUntil, spinUntil, runWithDeadline); no test sleeps for a "long enough" time.
// Helper threads are std::jthreads whose loops honor their stop token, so a failed REQUIRE
// cannot leave a thread running. Most of the value of this file comes from running it under
// ThreadSanitizer as well (tests/README.md).
#include "BookTestAccess.h"
#include "FakeConnector.h"
#include "ReferenceBook.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <latch>
#include <memory>
#include <set>
#include <sstream>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

using namespace clobtest;

namespace {

const std::string kSym = "BTCUSDT";

// Busy-waits (yielding, never sleeping) until `predicate` holds or `timeout` (scaled) passes.
// Used where the moment matters -- to act right after a state change -- and waitUntil's polling
// interval would make the interleaving coarser.
bool spinUntil(const std::function<bool()>& predicate, std::chrono::milliseconds timeout = kDefaultTimeout) {
    const auto deadline = std::chrono::steady_clock::now() + scaled(timeout);
    while (!predicate()) {
        if (std::chrono::steady_clock::now() >= deadline) return predicate();
        std::this_thread::yield();
    }
    return true;
}

// The fake's record of connection `id` (it outlives the connection object).
ConnectionRecord connectionRecord(const FakeConnector& fake, int id) {
    for (const auto& record : fake.connections()) {
        if (record.id == id) return record;
    }
    FAIL("no connection #" << id);
    return {};
}

std::string describe(const PrintedBook& printed) {
    std::ostringstream os;
    os << printed.symbol << " id " << printed.lastUpdateID << " bids " << toString(printed.bids)
       << " asks " << toString(printed.asks);
    return os.str();
}

// One simulated exchange feed for the multi-symbol test; only its I/O thread touches it until
// that thread is joined. The simulator is deterministic, so a second one built from the same
// seed replays the same stream: the expected book at any update ID is computed afterwards.
struct Feed {
    Feed(const std::string& symbol, std::uint64_t seed, std::int64_t firstId)
        : seed(seed), firstId(firstId), exchange(symbol, seed, firstId) {}
    std::uint64_t seed;
    std::int64_t firstId;
    ExchangeSimulator exchange;
    bool emitFailed = false;
};

// Number of `printed` books (all of `feed`'s symbol) that are not the exchange's book at their
// update ID, found by replaying the feed's stream; `firstMismatch` describes the first one.
int countMismatches(const Feed& feed, std::vector<PrintedBook> printed, std::string& firstMismatch) {
    std::stable_sort(printed.begin(), printed.end(),
                     [](const auto& a, const auto& b) { return a.lastUpdateID < b.lastUpdateID; });
    ExchangeSimulator replay(feed.exchange.symbol(), feed.seed, feed.firstId);
    int mismatches = 0;
    for (const auto& book : printed) {
        while (replay.lastUpdateId() < book.lastUpdateID) replay.next();
        if (replay.lastUpdateId() != book.lastUpdateID || replay.book().bids() != book.bids ||
            replay.book().asks() != book.asks) {
            if (mismatches++ == 0) firstMismatch = describe(book);
        }
    }
    return mismatches;
}

}

TEST_SUITE("concurrency") {

// What: a book printed by the control thread while the worker applies events is always one
// consistent state -- bids, asks and last update ID of the same moment, never half an event --
// and printed IDs never go backwards. (performUpdate holds the book mutex for a whole event;
// printTrees copies the book under the same mutex.)
// How: event k (U = u = 1000 + k) sets bid 100 AND ask 101 to quantity k, so in every consistent
// state both quantities equal ID - 1000 (both sides empty at ID 1000). An I/O thread emits 20000
// such events, pausing every 100 events until the control thread has printed once more, so the
// prints are spread over the whole stream. The control thread prints and parses the book until
// it shows the last ID; every printed book must satisfy the invariant. A probe thread (test-only;
// it calls no Book method) also samples the book under its mutex with try_lock as often as it
// can, and every sample must satisfy the invariant too: the mutex is not fair, so a blocked
// reader such as the control thread seldom gets in between two steps of a worker that releases
// and re-takes it. (Measured with a mutant that released the mutex between the bid and the ask
// update: the prints alone caught it in 6 of 20 runs, with the probe in 20 of 20.)
TEST_CASE("Concurrency - a printed book is never torn while events are applied") {
    CoutCapture out;
    FakeConnector fake;
    Book book(fake);
    constexpr std::int64_t kBase = 1000;
    constexpr int kEvents = 20000;
    fake.queueSnapshot(kSym, makeSnapshot(kBase));
    REQUIRE(book.addSymbol(kSym) == OK);

    std::atomic<int> prints{0};
    std::atomic<bool> ioFailed{false};
    std::jthread io([&](std::stop_token stop) {
        for (int k = 1; k <= kEvents && !stop.stop_requested(); ++k) {
            const auto quantity = std::to_string(k);
            if (!fake.emit(kSym, makeEvent(kBase + k, kBase + k, {{"100", quantity}}, {{"101", quantity}}))) {
                ioFailed = true;
                return;
            }
            if (k % 100 == 0) {
                const int seen = prints.load();
                if (!waitUntil([&] { return prints.load() > seen || stop.stop_requested(); })) {
                    ioFailed = true;
                    return;
                }
            }
        }
    });

    // The probe (see the comment above). It holds the SymbolStruct, which outlives it: the symbol
    // is not removed during the test and the probe is joined before the Book is destroyed.
    SymbolStruct& symbolState = BookTestAccess::symbolStruct(book, kSym);
    std::atomic<int> probeSamples{0};
    std::atomic<int> probeTorn{0};
    std::string firstProbeTorn;   // written by the probe only, read after it has been joined
    std::jthread probe([&](std::stop_token stop) {
        while (!stop.stop_requested()) {
            const auto sample = BookTestAccess::tryState(symbolState);
            if (!sample) continue;
            ++probeSamples;
            const auto k = sample->lastUpdateID - kBase;
            const LevelList bids = k == 0 ? LevelList{} : LevelList{{"100", std::to_string(k)}};
            const LevelList asks = k == 0 ? LevelList{} : LevelList{{"101", std::to_string(k)}};
            if ((sample->bids != bids || sample->asks != asks) && probeTorn++ == 0) {
                firstProbeTorn = "ID " + std::to_string(sample->lastUpdateID) + ", " +
                                 std::to_string(sample->bids.size()) + " bid / " +
                                 std::to_string(sample->asks.size()) + " ask levels" +
                                 (sample->bids.empty() ? "" : ", bid quantity " + sample->bids[0].second) +
                                 (sample->asks.empty() ? "" : ", ask quantity " + sample->asks[0].second);
            }
        }
    });

    int torn = 0;
    int backwards = 0;
    std::string firstTorn;
    std::set<std::int64_t> distinctIds;
    std::int64_t lastSeen = kBase;
    const auto deadline = std::chrono::steady_clock::now() + scaled(std::chrono::seconds{30});
    while (!ioFailed && std::chrono::steady_clock::now() < deadline) {
        out.clear();
        book.printSymbolTree(kSym);
        const auto printed = parsePrintedBooks(out.str());
        ++prints;
        if (printed.size() != 1) {
            ++torn;
            firstTorn = "unparsable output: " + out.str();
            break;
        }
        const auto& seen = printed[0];
        const auto k = seen.lastUpdateID - kBase;
        const LevelList bids = k == 0 ? LevelList{} : LevelList{{"100", std::to_string(k)}};
        const LevelList asks = k == 0 ? LevelList{} : LevelList{{"101", std::to_string(k)}};
        if (seen.bids != bids || seen.asks != asks) {
            if (torn++ == 0) firstTorn = describe(seen);
        }
        if (seen.lastUpdateID < lastSeen) ++backwards;
        lastSeen = seen.lastUpdateID;
        distinctIds.insert(seen.lastUpdateID);
        if (lastSeen == kBase + kEvents) break;
    }
    io.request_stop();
    io.join();
    probe.request_stop();
    probe.join();

    CHECK_FALSE(ioFailed);
    CHECK(lastSeen == kBase + kEvents);
    CHECK_MESSAGE(torn == 0, "first inconsistent print: " << firstTorn);
    CHECK(backwards == 0);
    CHECK(probeSamples.load() > 0);
    CHECK_MESSAGE(probeTorn.load() == 0, "first inconsistent probe sample: " << firstProbeTorn);
    MESSAGE(prints.load() << " prints observed " << distinctIds.size() << " distinct update IDs; the probe took "
                          << probeSamples.load() << " samples");
}

// What: several symbols, each fed by its own I/O thread at the same time, are processed by their
// own workers without interfering: every book printed meanwhile equals that symbol's exchange
// book at the printed ID (consistent and not mixed with another symbol), the watchlist can be
// listed meanwhile, and each final book equals its own exchange's book with no resync needed.
// How: 4 ExchangeSimulators (different seeds and ID ranges); a latch releases their 4 I/O
// threads together (2000 events each, each pausing every 100
// events until the control thread has completed another round, so the rounds are spread over the
// streams); the control thread prints all 4 books and lists the watchlist in a loop until the
// feeds are done; afterwards each printed book is compared with its stream replayed up to the
// printed ID.
TEST_CASE("Concurrency - symbols fed by separate I/O threads stay consistent and independent") {
    CoutCapture out;
    FakeConnector fake;
    Book book(fake);
    const std::vector<std::string> symbols{"BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT"};
    std::vector<std::unique_ptr<Feed>> feeds;
    for (std::size_t i = 0; i < symbols.size(); ++i) {
        feeds.push_back(std::make_unique<Feed>(symbols[i], 100 + i, 1'000'000 * static_cast<std::int64_t>(i + 1)));
        fake.queueSnapshot(symbols[i], feeds.back()->exchange.snapshot());
        REQUIRE(book.addSymbol(symbols[i]) == OK);
    }

    constexpr int kEvents = 2000;
    std::latch startGate{1};
    std::atomic<int> finished{0};
    std::atomic<int> printRounds{0};
    std::vector<std::jthread> ioThreads;
    for (const auto& feedPtr : feeds) {
        ioThreads.emplace_back([&, feed = feedPtr.get()](std::stop_token stop) {
            startGate.wait();
            for (int i = 0; i < kEvents && !stop.stop_requested(); ++i) {
                if (!fake.emit(feed->exchange.symbol(), feed->exchange.next())) {
                    feed->emitFailed = true;
                    break;
                }
                if (i % 100 == 99) {
                    const int seen = printRounds.load();
                    if (!waitUntil([&] { return printRounds.load() > seen || stop.stop_requested(); })) {
                        feed->emitFailed = true;
                        break;
                    }
                }
            }
            ++finished;
        });
    }
    startGate.count_down();

    auto sortedSymbols = symbols;
    std::sort(sortedSymbols.begin(), sortedSymbols.end());
    std::vector<PrintedBook> observed;
    int badPrints = 0;
    int badLists = 0;
    const auto deadline = std::chrono::steady_clock::now() + scaled(std::chrono::seconds{30});
    while (finished.load() < static_cast<int>(feeds.size()) && std::chrono::steady_clock::now() < deadline) {
        out.clear();
        for (const auto& symbol : symbols) book.printSymbolTree(symbol);
        auto printed = parsePrintedBooks(out.str());
        if (printed.size() != symbols.size()) {
            ++badPrints;
        } else {
            for (std::size_t i = 0; i < symbols.size(); ++i) {
                if (printed[i].symbol != symbols[i]) ++badPrints;
                observed.push_back(std::move(printed[i]));
            }
        }
        out.clear();
        book.printSymbols();
        auto lines = splitLines(out.str());
        if (lines.empty() || !lines.back().empty()) {
            ++badLists;
        } else {
            lines.pop_back();
            std::sort(lines.begin(), lines.end());
            if (lines != sortedSymbols) ++badLists;
        }
        ++printRounds;
    }
    for (auto& thread : ioThreads) thread.join();

    CHECK(badPrints == 0);
    CHECK(badLists == 0);
    int mismatches = 0;
    std::string firstMismatch;
    for (const auto& feed : feeds) {
        std::vector<PrintedBook> printed;
        for (const auto& book : observed) {
            if (book.symbol == feed->exchange.symbol()) printed.push_back(book);
        }
        mismatches += countMismatches(*feed, std::move(printed), firstMismatch);
    }
    CHECK_MESSAGE(mismatches == 0, "first print that matches no exchange state: " << firstMismatch);
    MESSAGE(observed.size() << " books printed while streaming");
    for (const auto& feed : feeds) {
        const auto& symbol = feed->exchange.symbol();
        CAPTURE(symbol);
        CHECK_FALSE(feed->emitFailed);
        REQUIRE(BookTestAccess::waitForLastUpdateID(book, symbol, feed->exchange.lastUpdateId()));
        CHECK(BookTestAccess::state(book, symbol) == feed->exchange.book().state());
        CHECK(fake.snapshotRequests(symbol) == 1);
    }
}

// What: the control thread can add and remove other symbols while a symbol's worker and I/O
// thread are busy, without disturbing that symbol: no event lost, nothing mixed up, its stream
// untouched. Adding symbols rehashes the watchlist (an unordered_map) while the running worker
// holds a reference to its SymbolStruct, which must stay valid.
// How: an I/O thread streams 5000 simulated BTCUSDT events, pausing every 250 events until the
// control thread has completed another round of adding 8 other symbols and removing them again
// (snapshots from fallbacks). Then BTCUSDT's book equals the reference, its connection is still
// the original one, and every other connection has been released.
TEST_CASE("Concurrency - adding and removing other symbols while a symbol streams") {
    FakeConnector fake;
    Book book(fake);
    ExchangeSimulator exchange(kSym, 7);
    fake.queueSnapshot(kSym, exchange.snapshot());
    REQUIRE(book.addSymbol(kSym) == OK);
    const int btcConnection = fake.newestConnection(kSym)->id;

    std::vector<std::string> others;
    for (int i = 0; i < 8; ++i) {
        others.push_back("ALT" + std::to_string(i) + "USDT");
        fake.setSnapshotFallback(others.back(), [](const std::string&) {
            return makeSnapshot(1, {{"1", "1"}}, {{"2", "1"}});
        });
    }

    constexpr int kEvents = 5000;
    std::atomic<int> rounds{0};
    std::atomic<bool> ioDone{false};
    std::atomic<bool> ioFailed{false};
    std::jthread io([&](std::stop_token stop) {
        for (int i = 1; i <= kEvents && !stop.stop_requested(); ++i) {
            if (!fake.emit(kSym, exchange.next())) {
                ioFailed = true;
                break;
            }
            if (i % 250 == 0) {
                const int seen = rounds.load();
                if (!waitUntil([&] { return rounds.load() > seen || stop.stop_requested(); })) {
                    ioFailed = true;
                    break;
                }
            }
        }
        ioDone = true;
    });

    int addFailures = 0;
    int removeFailures = 0;
    const auto deadline = std::chrono::steady_clock::now() + scaled(std::chrono::seconds{30});
    while (!ioDone.load() && std::chrono::steady_clock::now() < deadline) {
        for (const auto& symbol : others) addFailures += book.addSymbol(symbol) != OK;
        for (const auto& symbol : others) removeFailures += book.removeSymbol(symbol) != OK;
        ++rounds;
    }
    io.request_stop();
    io.join();

    CHECK_FALSE(ioFailed);
    CHECK(rounds.load() >= kEvents / 250);
    CHECK(addFailures == 0);
    CHECK(removeFailures == 0);
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, exchange.lastUpdateId()));
    CHECK(BookTestAccess::state(book, kSym) == exchange.book().state());
    CHECK(fake.snapshotRequests(kSym) == 1);
    CHECK(fake.newestConnection(kSym)->id == btcConnection);
    CHECK(fake.liveSubscriptions(kSym) == 1);
    CHECK(fake.openConnections() == 1);
    CHECK(BookTestAccess::symbols(book) == std::vector<std::string>{kSym});
}

// What: while a symbol's worker waits for a REST snapshot (recovery after a gap), the control
// thread is not blocked: printing that symbol reports recovery instead of exposing the stale
// book, and the user can still add, print and remove another symbol and list the watchlist.
// How: close BTCUSDT's snapshot gate, emit a gap event, wait until the worker's resync request is
// blocked at the gate; run the control operations under a deadline (a hang terminates the test);
// check their output; open the gate and verify printing resumes with the recovered snapshot,
// even though the snapshot covers the buffered event and leaves nothing to apply.
TEST_CASE("Concurrency - a worker waiting for a resync snapshot does not block the control thread") {
    CoutCapture out;
    FakeConnector fake;
    Book book(fake);
    OpenGateOnExit gate(fake, kSym);
    fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(book.addSymbol(kSym) == OK);
    fake.queueSnapshot(kSym, makeSnapshot(200, {{"90", "5"}}, {{"110", "5"}}));
    fake.closeSnapshotGate(kSym);
    REQUIRE(fake.emit(kSym, makeEvent(150, 150, {{"95", "1"}}, {})));
    REQUIRE(fake.waitForSnapshotRequests(kSym, 2, kDefaultTimeout));

    fake.queueSnapshot("ETHUSDT", makeSnapshot(7, {{"10", "1"}}, {{"11", "1"}}));
    int addStatus = -1;
    int removeStatus = -1;
    std::string recoveringOutput;
    std::string listed;
    runWithDeadline("control thread while BTCUSDT's worker waits for its snapshot", kDefaultTimeout, [&] {
        const auto beforePrint = out.str().size();
        book.printSymbolTree(kSym);
        recoveringOutput = out.str().substr(beforePrint);
        addStatus = book.addSymbol("ETHUSDT");
        book.printSymbolTree("ETHUSDT");
        const auto before = out.str().size();
        book.printSymbols();
        listed = out.str().substr(before);
        removeStatus = book.removeSymbol("ETHUSDT");
    });
    CHECK(fake.snapshotsInFlight(kSym) == 1);   // the worker is still waiting
    CHECK(addStatus == OK);
    CHECK(removeStatus == OK);
    CHECK((listed == "BTCUSDT\nETHUSDT\n\n" || listed == "ETHUSDT\nBTCUSDT\n\n"));
    CHECK(recoveringOutput == kSym + " is recovering. Try again shortly.\n");
    const auto printed = parsePrintedBooks(out.str());
    REQUIRE(printed.size() == 1);   // only the healthy symbol; no stale BTCUSDT book
    CHECK(printed[0].symbol == "ETHUSDT");
    CHECK(printed[0].lastUpdateID == 7);
    CHECK(printed[0].bids == LevelList{{"10", "1"}});
    CHECK(printed[0].asks == LevelList{{"11", "1"}});

    fake.openSnapshotGate(kSym);
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 200));
    CHECK(BookTestAccess::state(book, kSym) == BookState{{{"90", "5"}}, {{"110", "5"}}, 200});

    // The snapshot's ID is already visible internally before recovery finishes. Wait for
    // public printing to resume, without emitting a subsequent event: checkEvents discards
    // the buffered event at ID 150, so the reconciled batch is empty.
    std::vector<PrintedBook> recovered;
    REQUIRE(waitUntil([&] {
        out.clear();
        book.printSymbolTree(kSym);
        recovered = parsePrintedBooks(out.str());
        return !recovered.empty();
    }));
    REQUIRE(recovered.size() == 1);
    CHECK(recovered[0].symbol == kSym);
    CHECK(recovered[0].lastUpdateID == 200);
    CHECK(recovered[0].bids == LevelList{{"90", "5"}});
    CHECK(recovered[0].asks == LevelList{{"110", "5"}});
    CHECK(fake.snapshotRequests(kSym) == 2);
}

// What: removeSymbol while the connector's I/O thread is in the middle of delivering events is
// safe and does not hang: the worker stops, the stream unsubscribes (which waits for a delivery
// in progress) before it is destroyed, and later deliveries are dropped instead of reaching the
// destroyed stream (ASan/TSan would report a use after free). Repeated 25 times to vary the
// interleaving.
// How: each cycle adds BTCUSDT, starts an I/O thread that emits simulated events to that
// connection until an emit is dropped, waits until the worker has applied 100+ events, removes
// the symbol under a deadline, and waits for the I/O thread to see its emits dropped. The
// connection must be unsubscribed before it was destroyed, and also disconnected.
TEST_CASE("Concurrency - removing a symbol while its I/O thread is delivering events") {
    FakeConnector fake;
    Book book(fake);
    constexpr int kCycles = 25;
    for (int cycle = 0; cycle < kCycles; ++cycle) {
        CAPTURE(cycle);
        ExchangeSimulator exchange(kSym, 1000 + cycle);
        const auto firstId = exchange.lastUpdateId();
        fake.queueSnapshot(kSym, exchange.snapshot());
        REQUIRE(book.addSymbol(kSym) == OK);
        const int connection = fake.newestConnection(kSym)->id;

        std::atomic<bool> ioEnded{false};
        std::jthread io([&](std::stop_token stop) {
            while (!stop.stop_requested() && fake.emitToConnection(connection, exchange.next())) {
            }
            ioEnded = true;
        });
        REQUIRE(waitUntil([&] { return BookTestAccess::lastUpdateID(book, kSym) > firstId + 100; }));
        int status = -1;
        runWithDeadline("removeSymbol while events are being delivered", kDefaultTimeout,
                        [&] { status = book.removeSymbol(kSym); });
        CHECK(status == OK);
        const bool endedByItself = waitUntil([&] { return ioEnded.load(); });   // an emit was dropped
        io.request_stop();   // only matters if the check above failed
        io.join();
        CHECK(endedByItself);

        const auto record = connectionRecord(fake, connection);
        CHECK(record.unsubscribeCalls >= 1);
        CHECK(record.disconnectCalls >= 1);
        CHECK(record.destroyed);
        CHECK(record.dropped >= 1);
        const auto id = std::to_string(connection);
        CHECK(fake.logIndex("unsubscribe#" + id) < fake.logIndex("destroy#" + id));
    }
    CHECK(fake.openConnections() == 0);
    CHECK(fake.liveSubscriptions() == 0);
}

// What: an event that arrives just as the worker finishes the previous batch and goes back to
// waiting is not lost (no lost wake-up between safeUpdatePending's notify and safeSwapPending's
// wait).
// How: ping-pong 3000 times: emit one event, then spin (yield, no sleep) until the worker has
// applied it, and emit the next one right away -- i.e. while the worker is returning to its
// queue. A lost wake-up would leave an event unapplied and the bounded wait (2 s) would fail.
TEST_CASE("Concurrency - an event arriving as the worker goes back to waiting is not lost") {
    FakeConnector fake;
    Book book(fake);
    constexpr std::int64_t kBase = 500;
    constexpr int kRounds = 3000;
    fake.queueSnapshot(kSym, makeSnapshot(kBase));
    REQUIRE(book.addSymbol(kSym) == OK);
    auto& symbol = BookTestAccess::symbolStruct(book, kSym);

    int lost = 0;
    for (int k = 1; k <= kRounds; ++k) {
        REQUIRE(fake.emit(kSym, makeEvent(kBase + k, kBase + k, {{"100", std::to_string(k)}}, {})));
        if (!spinUntil([&] { return BookTestAccess::state(symbol).lastUpdateID == kBase + k; },
                       std::chrono::seconds{2})) {
            lost = k;
            break;
        }
    }
    CHECK_MESSAGE(lost == 0, "event " << kBase + lost << " was not applied within 2 s");
    CHECK(BookTestAccess::state(symbol) == BookState{{{"100", std::to_string(kRounds)}}, {}, kBase + kRounds});
    CHECK(fake.snapshotRequests(kSym) == 1);
}

// What: when one symbol's worker fails, the other symbols keep working -- their workers and I/O
// threads continue and their books stay correct -- while the failed symbol is terminated, its
// message printed once and its stream stopped. The control thread can then add the failed symbol
// back while another symbol streams.
// How: ETHUSDT streams 3000 simulated events on its I/O thread while BTCUSDT's I/O thread delivers
// an event with a 3-field row (a latch starts both together). Wait for BTCUSDT's termination, its
// message and its stream stop; ETHUSDT's book equals the reference. Then, while ETHUSDT streams
// 2000 more events, add BTCUSDT back (snapshot 300) and apply an event to it.
TEST_CASE("Concurrency - a failing worker does not disturb the other symbols") {
    CoutCapture out;
    FakeConnector fake;
    Book book(fake);
    ExchangeSimulator eth("ETHUSDT", 5, 7'000'000);
    fake.queueSnapshot(kSym, makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    fake.queueSnapshot("ETHUSDT", eth.snapshot());
    REQUIRE(book.addSymbol(kSym) == OK);
    REQUIRE(book.addSymbol("ETHUSDT") == OK);
    const int btcConnection = fake.newestConnection(kSym)->id;

    std::atomic<bool> ethFailed{false};
    auto streamEth = [&](int events) {
        return [&, events](std::stop_token stop) {
            for (int i = 0; i < events && !stop.stop_requested(); ++i) {
                if (!fake.emit("ETHUSDT", eth.next())) {
                    ethFailed = true;
                    return;
                }
            }
        };
    };

    {
        std::latch startGate{1};
        std::jthread ethIo([&, stream = streamEth(3000)](std::stop_token stop) {
            startGate.wait();
            stream(stop);
        });
        std::jthread btcIo([&] {
            startGate.wait();
            fake.emit(kSym, makeEvent(101, 101, {{"100", "1", "1"}}, {}));
        });
        startGate.count_down();
        REQUIRE(BookTestAccess::waitForTerminated(book, kSym));
        REQUIRE(out.waitFor("BTCUSDT malformed price level try adding back symbol.\n"));
        CHECK(waitUntil([&] {
            const auto record = connectionRecord(fake, btcConnection);
            return record.unsubscribeCalls == 1 && record.disconnectCalls == 1;
        }));
        // Explicitly: a jthread's destructor would request a stop first, cutting the stream short.
        ethIo.join();
        btcIo.join();
    }
    CHECK_FALSE(ethFailed);
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "ETHUSDT", eth.lastUpdateId()));
    CHECK(BookTestAccess::state(book, "ETHUSDT") == eth.book().state());
    CHECK_FALSE(BookTestAccess::terminated(book, "ETHUSDT"));
    CHECK(countOccurrences(out.str(), "try adding back symbol.") == 1);

    out.clear();
    book.printSymbolTree(kSym);
    CHECK(out.str() == "symbol terminated\n");

    {
        std::jthread ethIo(streamEth(2000));
        fake.queueSnapshot(kSym, makeSnapshot(300, {{"90", "2"}}, {{"110", "2"}}));
        CHECK(book.addSymbol(kSym) == OK);
        REQUIRE(fake.emit(kSym, makeEvent(301, 301, {{"91", "1"}}, {})));
        REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 301));
        CHECK(BookTestAccess::state(book, kSym) == BookState{{{"91", "1"}, {"90", "2"}}, {{"110", "2"}}, 301});
        ethIo.join();
    }
    CHECK_FALSE(ethFailed);
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "ETHUSDT", eth.lastUpdateId()));
    CHECK(BookTestAccess::state(book, "ETHUSDT") == eth.book().state());
    CHECK(fake.snapshotRequests("ETHUSDT") == 1);
}

// What: events the I/O thread delivers while the control thread is inside addSymbol, waiting for
// the REST snapshot, are queued and applied after the snapshot following the Binance procedure:
// the one older than the snapshot is dropped, the straddling one and later ones are applied.
// How: close the snapshot gate; a network thread waits until the snapshot is requested, emits
// [90,95] (bid 99), [96,101] (bid 98) and 102..150 (bid 100 = k), then opens the gate; the
// control thread's addSymbol returns OK and the book reaches ID 150 with the expected levels.
TEST_CASE("Concurrency - events delivered while addSymbol waits for the snapshot are applied after it") {
    FakeConnector fake;
    Book book(fake);
    fake.queueSnapshot(kSym, makeSnapshot(100, {{"97", "3"}}, {{"200", "1"}}));
    fake.closeSnapshotGate(kSym);
    std::atomic<bool> networkOk{false};
    std::jthread network([&] {
        bool ok = fake.waitForSnapshotRequests(kSym, 1, kDefaultTimeout);
        ok = fake.emit(kSym, makeEvent(90, 95, {{"99", "9"}}, {})) && ok;
        ok = fake.emit(kSym, makeEvent(96, 101, {{"98", "1"}}, {})) && ok;
        for (int k = 102; k <= 150; ++k) {
            ok = fake.emit(kSym, makeEvent(k, k, {{"100", std::to_string(k)}}, {})) && ok;
        }
        networkOk = ok;
        fake.openSnapshotGate(kSym);
    });
    const int status = book.addSymbol(kSym);
    network.join();
    REQUIRE(status == OK);
    CHECK(networkOk);
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, 150));
    CHECK(BookTestAccess::state(book, kSym) ==
          BookState{{{"100", "150"}, {"98", "1"}, {"97", "3"}}, {{"200", "1"}}, 150});
    CHECK(fake.snapshotRequests(kSym) == 1);
}

// What: adding a symbol back the moment its worker fails -- while the worker may still be
// logging, printing its message and stopping its stream -- is safe: addSymbol's removal joins
// the old worker first, the old stream is stopped by the worker and again on destruction, and
// the new symbol starts from its own snapshot. Repeated 20 times.
// How: each round adds BTCUSDT (snapshot 1000 x round), checks the book, delivers an event with a
// 3-field row and spins until the terminated flag is set, so the next round's addSymbol runs
// while the old worker is still in its failure handling. Finally all 20 messages were printed
// intact and every connection was unsubscribed and disconnected twice and destroyed.
TEST_CASE("Concurrency - re-adding a symbol the moment its worker fails") {
    CoutCapture out;
    FakeConnector fake;
    Book book(fake);
    constexpr int kRounds = 20;
    for (int round = 1; round <= kRounds; ++round) {
        CAPTURE(round);
        const std::int64_t id = 1000 * round;
        fake.queueSnapshot(kSym, makeSnapshot(id, {{"100", std::to_string(round)}}, {}));
        REQUIRE(book.addSymbol(kSym) == OK);
        CHECK(BookTestAccess::state(book, kSym) == BookState{{{"100", std::to_string(round)}}, {}, id});
        REQUIRE(fake.emit(kSym, makeEvent(id + 1, id + 1, {{"100", "1", "1"}}, {})));
        REQUIRE(spinUntil([&] { return BookTestAccess::terminated(book, kSym); }));
    }
    CHECK(book.removeSymbol(kSym) == OK);
    CHECK(countOccurrences(out.str(), "BTCUSDT malformed price level try adding back symbol.\n") == kRounds);
    CHECK(fake.openConnections() == 0);
    const auto records = fake.connections();
    CHECK(records.size() == kRounds);
    for (const auto& record : records) {
        CAPTURE(record.id);
        CHECK(record.unsubscribeCalls == 2);
        CHECK(record.disconnectCalls == 2);
        CHECK(record.destroyed);
    }
}

}
