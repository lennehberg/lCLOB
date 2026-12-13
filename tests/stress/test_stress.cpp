// Stress tests (assignment section 14): large volumes through the real worker pipeline, each
// result compared with the independent reference model (ExchangeSimulator / ReferenceBook).
// Volumes are divided by CLOB_TEST_TIMEOUT_SCALE in sanitizer builds, which run 4-20x slower.
// Elapsed times are reported with MESSAGE for information only; they are machine-dependent and
// not asserted.
#include "BookTestAccess.h"
#include "FakeConnector.h"
#include "ReferenceBook.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <latch>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using namespace clobtest;

namespace {

const std::string kSym = "BTCUSDT";
// Below CTest's per-test timeout (60 s, both scaled), so a stalled wait fails with a message
// instead of being killed.
constexpr std::chrono::seconds kLongWait{30};

// `count`, reduced in slow (sanitizer) builds.
int volume(int count) {
    return std::max(1, static_cast<int>(count / timeoutScale()));
}

double secondsSince(std::chrono::steady_clock::time_point start) {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
}

}

TEST_SUITE("stress") {

// What: a long stream on one symbol (100000 events, about 200000 update IDs) keeps the book equal
// to the reference, with a single snapshot (no spurious gap or resync).
// How: an I/O thread emits the ExchangeSimulator's events; wait for the last ID; compare the whole
// book; report the throughput.
TEST_CASE("Stress - 100000 events on one symbol match the reference") {
    FakeConnector fake;
    Book book(fake);
    ExchangeSimulator exchange(kSym, 42);
    fake.queueSnapshot(kSym, exchange.snapshot());
    REQUIRE(book.addSymbol(kSym) == OK);

    const int events = volume(100'000);
    const auto start = std::chrono::steady_clock::now();
    std::atomic<bool> ioFailed{false};
    {
        std::jthread io([&](std::stop_token stop) {
            for (int i = 0; i < events && !stop.stop_requested(); ++i) {
                if (!fake.emit(kSym, exchange.next())) {
                    ioFailed = true;
                    return;
                }
            }
        });
        io.join();   // explicitly: a jthread's destructor would request a stop first
    }
    CHECK_FALSE(ioFailed);
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, exchange.lastUpdateId(), kLongWait));
    const auto elapsed = secondsSince(start);
    CHECK(BookTestAccess::state(book, kSym) == exchange.book().state());
    CHECK(fake.snapshotRequests(kSym) == 1);
    MESSAGE(events << " events applied in " << elapsed << " s (" << static_cast<long>(events / elapsed)
                   << " events/s)");
}

// What: 16 symbols streaming at the same time, each on its own I/O thread, are all kept exactly
// in sync with their own exchange; afterwards destroying the Book releases all 16 streams.
// How: 16 simulators (different seeds and ID ranges); a latch releases 16 I/O threads at once,
// 5000 events each; compare every book; destroy the Book under a deadline.
TEST_CASE("Stress - 16 symbols streaming at once stay in sync") {
    FakeConnector fake;
    auto book = std::make_unique<Book>(fake);
    constexpr int kSymbols = 16;
    const int events = volume(5000);
    std::vector<std::unique_ptr<ExchangeSimulator>> exchanges;
    for (int i = 0; i < kSymbols; ++i) {
        const auto symbol = "SYM" + std::to_string(i) + "USDT";
        exchanges.push_back(std::make_unique<ExchangeSimulator>(symbol, 500 + i, 1'000'000LL * (i + 1)));
        fake.queueSnapshot(symbol, exchanges.back()->snapshot());
        REQUIRE(book->addSymbol(symbol) == OK);
    }

    const auto start = std::chrono::steady_clock::now();
    std::atomic<int> ioFailures{0};
    {
        std::latch startGate{1};
        std::vector<std::jthread> ioThreads;
        for (const auto& exchangePtr : exchanges) {
            ioThreads.emplace_back([&, exchange = exchangePtr.get()](std::stop_token stop) {
                startGate.wait();
                for (int i = 0; i < events && !stop.stop_requested(); ++i) {
                    if (!fake.emit(exchange->symbol(), exchange->next())) {
                        ++ioFailures;
                        return;
                    }
                }
            });
        }
        startGate.count_down();
        for (auto& thread : ioThreads) thread.join();   // a jthread's destructor would request a stop first
    }
    CHECK(ioFailures.load() == 0);
    int mismatches = 0;
    for (const auto& exchange : exchanges) {
        CAPTURE(exchange->symbol());
        REQUIRE(BookTestAccess::waitForLastUpdateID(*book, exchange->symbol(), exchange->lastUpdateId(), kLongWait));
        mismatches += BookTestAccess::state(*book, exchange->symbol()) != exchange->book().state();
        mismatches += fake.snapshotRequests(exchange->symbol()) != 1;
    }
    CHECK(mismatches == 0);
    MESSAGE(kSymbols << " x " << events << " events applied in " << secondsSince(start) << " s");

    CHECK(fake.openConnections() == kSymbols);
    runWithDeadline("destroying a Book with 16 streaming symbols", kDefaultTimeout, [&] { book.reset(); });
    CHECK(fake.openConnections() == 0);
    CHECK(fake.liveSubscriptions() == 0);
}

// What: 200 add / stream / remove cycles (over 4 symbol names) leave nothing behind: every cycle
// syncs a fresh book from its own snapshot, every connection is released, and the watchlist ends
// empty.
// How: each cycle uses a new simulator (new seed and IDs), adds the symbol, emits 20 events,
// compares the book with the reference and removes the symbol. Then every connection record must
// be unsubscribed, disconnected and destroyed.
TEST_CASE("Stress - 200 add and remove cycles leave nothing behind") {
    FakeConnector fake;
    Book book(fake);
    const std::vector<std::string> names{"BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT"};
    const int cycles = volume(200);
    int mismatches = 0;
    const auto start = std::chrono::steady_clock::now();
    for (int cycle = 0; cycle < cycles; ++cycle) {
        CAPTURE(cycle);
        const auto& symbol = names[cycle % names.size()];
        ExchangeSimulator exchange(symbol, 9000 + cycle, 10'000LL * (cycle + 1), 5);
        fake.queueSnapshot(symbol, exchange.snapshot());
        REQUIRE(book.addSymbol(symbol) == OK);
        for (int i = 0; i < 20; ++i) REQUIRE(fake.emit(symbol, exchange.next()));
        REQUIRE(BookTestAccess::waitForLastUpdateID(book, symbol, exchange.lastUpdateId()));
        mismatches += BookTestAccess::state(book, symbol) != exchange.book().state();
        REQUIRE(book.removeSymbol(symbol) == OK);
    }
    CHECK(mismatches == 0);
    MESSAGE(cycles << " add/remove cycles in " << secondsSince(start) << " s");
    CHECK(BookTestAccess::size(book) == 0);
    CHECK(fake.openConnections() == 0);
    CHECK(fake.liveSubscriptions() == 0);
    const auto records = fake.connections();
    CHECK(static_cast<int>(records.size()) == cycles);
    CHECK(std::all_of(records.begin(), records.end(), [](const ConnectionRecord& record) {
        return record.unsubscribeCalls >= 1 && record.disconnectCalls >= 1 && record.destroyed;
    }));
}

// What: a deep book -- a snapshot with 5000 levels per side -- is applied completely, updated by
// 10000 events, and printed in full and in order.
// How: an ExchangeSimulator with 5000 initial levels per side (events touch the top 1000 price
// steps); add, stream, compare with the reference; print once and compare the parsed printout.
TEST_CASE("Stress - deep snapshot of 5000 levels per side with 10000 updates") {
    CoutCapture out;
    FakeConnector fake;
    Book book(fake);
    ExchangeSimulator exchange(kSym, 77, 1000, 5000);
    fake.queueSnapshot(kSym, exchange.snapshot());

    auto start = std::chrono::steady_clock::now();
    REQUIRE(book.addSymbol(kSym) == OK);
    const auto addSeconds = secondsSince(start);
    const auto initial = exchange.book().state();
    CHECK(initial.bids.size() == 5000);
    CHECK(initial.asks.size() == 5000);
    CHECK(BookTestAccess::state(book, kSym) == initial);

    const int events = volume(10'000);
    start = std::chrono::steady_clock::now();
    for (int i = 0; i < events; ++i) REQUIRE(fake.emit(kSym, exchange.next()));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, exchange.lastUpdateId(), kLongWait));
    const auto streamSeconds = secondsSince(start);
    const auto expected = exchange.book().state();
    CHECK(BookTestAccess::state(book, kSym) == expected);

    start = std::chrono::steady_clock::now();
    book.printSymbolTree(kSym);
    const auto printSeconds = secondsSince(start);
    const auto printed = parsePrintedBooks(out.str());
    REQUIRE(printed.size() == 1);
    CHECK(printed[0].lastUpdateID == expected.lastUpdateID);
    CHECK(printed[0].bids == expected.bids);
    CHECK(printed[0].asks == expected.asks);
    MESSAGE("add with a 10000-level snapshot: " << addSeconds << " s; " << events << " events: "
                                                << streamSeconds << " s; printing "
                                                << expected.bids.size() + expected.asks.size()
                                                << " levels: " << printSeconds << " s");
}

// What: a stream with a gap every 500 events (10 events lost each time, as across a reconnect)
// recovers from all of them by resyncs and ends equal to the exchange; the worker never gives up.
// How: one I/O thread generates events and drops 10 of every 500; the snapshot fallback returns
// the simulator's current book. The simulator is shared by the I/O thread and the worker's
// snapshot request, so it is guarded by a mutex, and a gap is generated under one lock so that a
// snapshot never lands inside it. A snapshot can cover several gaps, so the number of resyncs is
// between 1 and the number of gaps.
TEST_CASE("Stress - repeated gaps are all recovered by resyncs") {
    FakeConnector fake;
    Book book(fake);
    ExchangeSimulator exchange(kSym, 1234);
    std::mutex exchangeMutex;
    fake.queueSnapshot(kSym, exchange.snapshot());
    fake.setSnapshotFallback(kSym, [&](const std::string&) {
        std::lock_guard lock(exchangeMutex);
        return exchange.snapshot();
    });
    REQUIRE(book.addSymbol(kSym) == OK);

    const int events = volume(10'000);
    int gaps = 0;
    std::atomic<bool> ioFailed{false};
    const auto start = std::chrono::steady_clock::now();
    {
        std::jthread io([&](std::stop_token stop) {
            for (int i = 1; i <= events && !stop.stop_requested(); ++i) {
                DepthEvent event;
                {
                    std::lock_guard lock(exchangeMutex);
                    if (i % 500 == 0) {
                        for (int lost = 0; lost < 10; ++lost) exchange.next();
                        ++gaps;
                    }
                    event = exchange.next();
                }
                if (!fake.emit(kSym, event)) {
                    ioFailed = true;
                    return;
                }
            }
        });
        io.join();   // explicitly: a jthread's destructor would request a stop first
    }
    CHECK_FALSE(ioFailed);
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, kSym, exchange.lastUpdateId(), kLongWait));
    CHECK(BookTestAccess::state(book, kSym) == exchange.book().state());
    CHECK_FALSE(BookTestAccess::terminated(book, kSym));
    const int resyncs = fake.snapshotRequests(kSym) - 1;
    CHECK(resyncs >= 1);
    CHECK(resyncs <= gaps);
    MESSAGE(events << " events with " << gaps << " gaps: " << resyncs << " resyncs, " << secondsSince(start)
                   << " s");
}

}
