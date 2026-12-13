// Offline end-to-end tests (assignment section 13): whole user sessions through main.cpp's
// command loop (run in process by cli/CliRunner.h), with the process-wide fake connector playing
// Binance -- deterministic snapshots and streams from ExchangeSimulator, delivered on separate
// I/O threads. Results are observed only the way a user observes them: through the CLI's output.
// The live Binance smoke test is in live/test_live_binance.cpp.
#include "CliRunner.h"
#include "FakeDefaultConnector.h"
#include "ReferenceBook.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <binance/common/logger.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <latch>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace clobtest;

namespace {

const std::string kSep = "=============================\n";

// main() sets the connector's log level to Debug, which logs every event on stderr; these tests
// stream thousands of events. While a test runs, Debug and Info lines are dropped (Warn and Error
// still reach stderr); the logging code itself still runs. The default sink is restored after.
struct QuietLogs {
    QuietLogs() {
        common::Logger::set_sink([](common::LogLevel level, std::string_view message) {
            if (level >= common::LogLevel::Warn) {
                std::fprintf(stderr, "%.*s\n", static_cast<int>(message.size()), message.data());
            }
        });
    }
    ~QuietLogs() { common::Logger::set_sink({}); }
    QuietLogs(const QuietLogs&) = delete;
    QuietLogs& operator=(const QuietLogs&) = delete;
};

FakeConnector& freshFake() {
    auto& fake = defaultFakeConnector();
    fake.reset();
    return fake;
}

// Sends "p <symbol>" until the printed book shows update ID `id` (bounded) and returns that book.
PrintedBook printWhenAt(CliSession& cli, const std::string& symbol, std::int64_t id) {
    const auto deadline = std::chrono::steady_clock::now() + scaled(kDefaultTimeout);
    PrintedBook last;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto books = parsePrintedBooks(cli.run("p " + symbol));
        if (books.size() == 1) {
            last = books[0];
            if (last.lastUpdateID == id) return last;
        }
    }
    FAIL_CHECK(symbol << " was not printed at update ID " << id << " (last printed ID: " << last.lastUpdateID << ")");
    return last;
}

// Sorted symbol lines of an `l` answer (which ends with an empty line).
std::vector<std::string> listed(const std::string& output) {
    auto lines = splitLines(output);
    REQUIRE_FALSE(lines.empty());
    CHECK(lines.back().empty());
    lines.pop_back();
    std::sort(lines.begin(), lines.end());
    return lines;
}

}

TEST_SUITE("e2e") {

// What: a complete session: add two symbols, follow their books while both streams run, list,
// remove one, quit; every book the user sees ends equal to its exchange's book and quitting
// releases every connection.
// How: two ExchangeSimulators stream 1000 events each on their own I/O threads (started together
// by a latch) while the user prints both books and lists the watchlist 20 times (each printout
// must parse, with IDs never going backwards); then each book is printed until it shows its last
// ID and compared with the reference; r, p of the removed symbol and q are checked exactly.
TEST_CASE("E2E - a CLI session follows two streaming symbols from add to quit") {
    QuietLogs quiet;
    auto& fake = freshFake();
    ExchangeSimulator btc("BTCUSDT", 31);
    ExchangeSimulator eth("ETHUSDT", 32, 9'000'000);
    fake.queueSnapshot("BTCUSDT", btc.snapshot());
    fake.queueSnapshot("ETHUSDT", eth.snapshot());
    CliSession cli;
    CHECK(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    CHECK(cli.run("a ETHUSDT") == "Symbol ETHUSDT added!\n");

    std::atomic<int> ioFailures{0};
    {
        std::latch startGate{1};
        auto stream = [&](ExchangeSimulator& exchange) {
            return [&](std::stop_token stop) {
                startGate.wait();
                for (int i = 0; i < 1000 && !stop.stop_requested(); ++i) {
                    if (!fake.emit(exchange.symbol(), exchange.next())) {
                        ++ioFailures;
                        return;
                    }
                }
            };
        };
        std::jthread btcIo(stream(btc));
        std::jthread ethIo(stream(eth));
        startGate.count_down();
        std::int64_t lastBtc = 0;
        std::int64_t lastEth = 0;
        for (int i = 0; i < 20; ++i) {
            const auto output = cli.run("p BTCUSDT p ETHUSDT l");
            const auto books = parsePrintedBooks(output);
            REQUIRE(books.size() == 2);
            CHECK(books[0].symbol == "BTCUSDT");
            CHECK(books[1].symbol == "ETHUSDT");
            CHECK(books[0].lastUpdateID >= lastBtc);
            CHECK(books[1].lastUpdateID >= lastEth);
            lastBtc = books[0].lastUpdateID;
            lastEth = books[1].lastUpdateID;
            CHECK((output.ends_with("BTCUSDT\nETHUSDT\n\n") || output.ends_with("ETHUSDT\nBTCUSDT\n\n")));
        }
        btcIo.join();   // explicitly: a jthread's destructor would request a stop first
        ethIo.join();
    }
    CHECK(ioFailures.load() == 0);

    const auto btcBook = printWhenAt(cli, "BTCUSDT", btc.lastUpdateId());
    CHECK(btcBook.bids == btc.book().bids());
    CHECK(btcBook.asks == btc.book().asks());
    const auto ethBook = printWhenAt(cli, "ETHUSDT", eth.lastUpdateId());
    CHECK(ethBook.bids == eth.book().bids());
    CHECK(ethBook.asks == eth.book().asks());
    CHECK(listed(cli.run("l")) == std::vector<std::string>{"BTCUSDT", "ETHUSDT"});

    CHECK(cli.run("r ETHUSDT") == "Symbol ETHUSDT removed!\n\n");
    CHECK(cli.run("p ETHUSDT") == "Symbol ETHUSDT not in book.\n");
    CHECK(cli.run("l") == "BTCUSDT\n\n");
    cli.send("q\n");
    REQUIRE(waitUntil([&] { return cli.exited(); }));
    CHECK(cli.finish().ends_with("\nquitting...\n"));
    CHECK(fake.openConnections() == 0);
    CHECK(fake.snapshotRequests("BTCUSDT") == 1);
    CHECK(fake.snapshotRequests("ETHUSDT") == 1);
}

// What: events that arrive while `a` is still waiting for the snapshot are reconciled with it as
// Binance prescribes: those the snapshot already contains are dropped, the rest are applied, and
// live events continue from there -- the user sees the exchange's book.
// How: generate 10 simulated events, taking the snapshot after the 5th; during the subscription
// (before the snapshot request) deliver an older event (u = the simulator's starting ID, a bid at
// 1.00 -- outside the simulated price range, so nothing later touches it) followed by the first 8
// events; the last 2 arrive after `a` returns. Re-applying the simulated events the snapshot
// contains would not change the book (each sets a level to the value the snapshot already has),
// so the older event is what shows whether old events are dropped: applied, it would add bid
// 1.00. The book printed at the last ID equals the exchange's book; one snapshot request.
TEST_CASE("E2E - events that arrive before the snapshot are reconciled with it") {
    QuietLogs quiet;
    auto& fake = freshFake();
    ExchangeSimulator exchange("BTCUSDT", 33);
    const auto olderEvent = makeEvent(exchange.lastUpdateId(), exchange.lastUpdateId(), {{"1.00", "7.00000000"}}, {});
    std::vector<DepthEvent> events;
    for (int i = 0; i < 5; ++i) events.push_back(exchange.next());
    fake.queueSnapshot("BTCUSDT", exchange.snapshot());
    for (int i = 0; i < 5; ++i) events.push_back(exchange.next());
    int delivered = 0;
    fake.onSubscribed("BTCUSDT", [&] {
        delivered += fake.emit("BTCUSDT", olderEvent);
        for (int i = 0; i < 8; ++i) delivered += fake.emit("BTCUSDT", events[i]);
    });

    CliSession cli;
    CHECK(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    CHECK(delivered == 9);
    REQUIRE(fake.emit("BTCUSDT", events[8]));
    REQUIRE(fake.emit("BTCUSDT", events[9]));
    const auto printed = printWhenAt(cli, "BTCUSDT", exchange.lastUpdateId());
    CHECK(printed.bids == exchange.book().bids());
    CHECK(printed.asks == exchange.book().asks());
    CHECK(fake.snapshotRequests("BTCUSDT") == 1);
}

// What: a connection interruption -- events lost while the connector reconnects, then the stream
// resumes -- is detected as a gap and repaired by one resync; the user sees the exchange's book.
// How: the I/O thread streams 300 events, loses 25, streams 300 more; the snapshot fallback
// returns the exchange's current book (the simulator is shared with the worker's snapshot request,
// so it is guarded by a mutex, and the lost events are generated under one lock). The book is
// printed at the last ID and compared; exactly two snapshot requests (initial + resync).
TEST_CASE("E2E - a connection interruption is repaired by a resync") {
    QuietLogs quiet;
    auto& fake = freshFake();
    ExchangeSimulator exchange("BTCUSDT", 34);
    std::mutex exchangeMutex;
    fake.queueSnapshot("BTCUSDT", exchange.snapshot());
    fake.setSnapshotFallback("BTCUSDT", [&](const std::string&) {
        std::lock_guard lock(exchangeMutex);
        return exchange.snapshot();
    });
    CliSession cli;
    CHECK(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");

    std::atomic<bool> ioFailed{false};
    {
        std::jthread io([&](std::stop_token stop) {
            for (int i = 0; i < 600 && !stop.stop_requested(); ++i) {
                DepthEvent event;
                {
                    std::lock_guard lock(exchangeMutex);
                    if (i == 300) {
                        for (int lost = 0; lost < 25; ++lost) exchange.next();
                    }
                    event = exchange.next();
                }
                if (!fake.emit("BTCUSDT", event)) {
                    ioFailed = true;
                    return;
                }
            }
        });
        io.join();   // explicitly: a jthread's destructor would request a stop first
    }
    CHECK_FALSE(ioFailed);
    const auto printed = printWhenAt(cli, "BTCUSDT", exchange.lastUpdateId());
    CHECK(printed.bids == exchange.book().bids());
    CHECK(printed.asks == exchange.book().asks());
    CHECK(fake.snapshotRequests("BTCUSDT") == 2);
    CHECK(fake.unscriptedSnapshotRequests() == 0);
}

// What: a malformed update makes the symbol's worker give up: the user is told to add the symbol
// back and `p` shows it as terminated; adding it back syncs from a fresh snapshot and tracking
// resumes.
// How: stream 200 simulated events, then an event with a 3-field row; wait for the message; `p`;
// `a` again with the exchange's current snapshot; stream 200 more events; the printed book equals
// the exchange's book.
TEST_CASE("E2E - a malformed update terminates the symbol and adding it back resumes tracking") {
    QuietLogs quiet;
    auto& fake = freshFake();
    ExchangeSimulator exchange("BTCUSDT", 35);
    fake.queueSnapshot("BTCUSDT", exchange.snapshot());
    CliSession cli;
    CHECK(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    for (int i = 0; i < 200; ++i) REQUIRE(fake.emit("BTCUSDT", exchange.next()));
    const auto next = exchange.lastUpdateId() + 1;
    REQUIRE(fake.emit("BTCUSDT", makeEvent(next, next, {{"100.00000000", "1.00000000", "1"}}, {})));
    REQUIRE(cli.waitForOutput("BTCUSDT malformed price level try adding back symbol.\n"));
    CHECK(cli.run("p BTCUSDT") == "BTCUSDT malformed price level try adding back symbol.\nsymbol terminated\n");

    fake.queueSnapshot("BTCUSDT", exchange.snapshot());
    CHECK(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    for (int i = 0; i < 200; ++i) REQUIRE(fake.emit("BTCUSDT", exchange.next()));
    const auto printed = printWhenAt(cli, "BTCUSDT", exchange.lastUpdateId());
    CHECK(printed.bids == exchange.book().bids());
    CHECK(printed.asks == exchange.book().asks());
    cli.finish();
    CHECK(fake.openConnections() == 0);
}

// What: end of input (Ctrl-D, or a closed pipe) while several symbols are streaming ends the
// program cleanly: the Book is destroyed while I/O threads are still delivering, every worker
// stops, every stream is released, and the I/O threads see their deliveries refused.
// How: add 3 symbols; 3 I/O threads emit to their connections until an emit is dropped; once
// each book has moved, close stdin; the CLI must return in time (else the test process is
// terminated) and the I/O threads must end by themselves.
TEST_CASE("E2E - end of input while symbols stream shuts everything down") {
    QuietLogs quiet;
    auto& fake = freshFake();
    const std::vector<std::string> symbols{"BTCUSDT", "ETHUSDT", "BNBUSDT"};
    std::vector<std::unique_ptr<ExchangeSimulator>> exchanges;
    for (const auto& symbol : symbols) {
        exchanges.push_back(std::make_unique<ExchangeSimulator>(symbol, 40 + exchanges.size()));
        fake.queueSnapshot(symbol, exchanges.back()->snapshot());
    }
    CliSession cli;
    CHECK(cli.run("a BTCUSDT a ETHUSDT a BNBUSDT") ==
          "Symbol BTCUSDT added!\nSymbol ETHUSDT added!\nSymbol BNBUSDT added!\n");

    // Read before the I/O threads start: from then on only its I/O thread touches a simulator.
    std::vector<std::int64_t> startIds;
    for (const auto& exchange : exchanges) startIds.push_back(exchange->lastUpdateId());
    std::atomic<int> ended{0};
    std::vector<std::jthread> ioThreads;
    for (const auto& exchangePtr : exchanges) {
        const int connection = fake.newestConnection(exchangePtr->symbol())->id;
        ioThreads.emplace_back([&, connection, exchange = exchangePtr.get()](std::stop_token stop) {
            while (!stop.stop_requested() && fake.emitToConnection(connection, exchange->next())) {
            }
            ++ended;
        });
    }
    for (std::size_t i = 0; i < symbols.size(); ++i) {
        CHECK(waitUntil([&] {
            const auto books = parsePrintedBooks(cli.run("p " + symbols[i]));
            return books.size() == 1 && books[0].lastUpdateID > startIds[i];
        }));
    }
    cli.finish();
    const bool endedByThemselves = waitUntil([&] { return ended.load() == 3; });   // emits dropped
    for (auto& thread : ioThreads) {
        thread.request_stop();   // only matters if the check above failed
        thread.join();
    }
    CHECK(endedByThemselves);
    CHECK(fake.openConnections() == 0);
    CHECK(fake.liveSubscriptions() == 0);
}

// What: payloads exactly as Binance sends them (JSON text, decoded by the connector's own model
// code) produce the expected printout, including Binance's 8-decimal strings printed in canonical
// form.
// How: the snapshot and the depthUpdate example from the Binance documentation (BNBBTC, U 157,
// u 160) plus a follow-up event, as JSON; the `p` output is compared exactly.
TEST_CASE("E2E - Binance JSON payloads produce the expected printout") {
    QuietLogs quiet;
    auto& fake = freshFake();
    fake.queueSnapshot("BNBBTC", snapshotFromJson(R"({"lastUpdateId":156,
        "bids":[["0.00240000","5.00000000"],["0.00230000","1.00000000"]],
        "asks":[["0.00260000","50.00000000"]]})"));
    CliSession cli;
    CHECK(cli.run("a BNBBTC") == "Symbol BNBBTC added!\n");
    REQUIRE(fake.emitJson("BNBBTC", R"({"e":"depthUpdate","E":1672515782136,"s":"BNBBTC","U":157,"u":160,
        "b":[["0.0024","10"]],"a":[["0.0026","100"]]})"));
    REQUIRE(fake.emitJson("BNBBTC", R"({"e":"depthUpdate","E":1672515782137,"s":"BNBBTC","U":161,"u":161,
        "b":[["0.00230000","0.00000000"]],"a":[["0.00270000","1.50000000"]]})"));
    printWhenAt(cli, "BNBBTC", 161);
    CHECK(cli.run("p BNBBTC") == "BNBBTC trees (Last Update ID):161\nbids: \nprice: 0.0024 quantity: 10\n" + kSep +
                                     "asks: \nprice: 0.0026 quantity: 100\nprice: 0.0027 quantity: 1.5\n" + kSep);
}

}
