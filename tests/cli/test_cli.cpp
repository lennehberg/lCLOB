// CLI tests (assignment section 12): main.cpp's command loop, run in process (cli/CliRunner.h)
// with scripted stdin and captured stdout, over the process-wide fake connector. Input is read as
// whitespace-separated tokens -- a command and its symbol may be on different lines -- and the
// tests keep that behavior. Output strings are asserted exactly as main.cpp prints them; where
// one has a defect (the "Unkown symbol" typo, the empty line after "removed!") the test asserts
// the actual text and says so.
#include "BookTestAccess.h"
#include "CliRunner.h"
#include "FakeDefaultConnector.h"
#include "TestHelpers.h"
#include "doctest.h"
#include <binance/common/logger.hpp>

#include <algorithm>
#include <string>
#include <vector>

using namespace clobtest;

namespace {

const std::string kSep = "=============================\n";

FakeConnector& freshFake() {
    auto& fake = defaultFakeConnector();
    fake.reset();
    return fake;
}

// Isolate tests that inspect or modify the process-wide logger setting.
struct RestoreLogLevel {
    common::LogLevel previous = common::Logger::level();
    ~RestoreLogLevel() { common::Logger::set_level(previous); }
};

// Command-line arguments as one string, for CAPTURE.
std::string joined(const std::vector<std::string>& args) {
    std::string text;
    for (const auto& arg : args) text += (text.empty() ? "'" : " '") + arg + "'";
    return text.empty() ? "(no arguments)" : text;
}

// Sorted lines of an `l` answer after checking its framing (symbols, then one empty line).
std::vector<std::string> listed(const std::string& output) {
    auto lines = splitLines(output);
    REQUIRE_FALSE(lines.empty());
    CHECK(lines.back().empty());
    lines.pop_back();
    std::sort(lines.begin(), lines.end());
    return lines;
}

}

TEST_SUITE("cli") {

// What: on start the CLI prints a welcome line and the command help, then waits for input; at
// end of input it exits.
// How: run with empty input; the output is exactly the welcome text.
TEST_CASE("CLI - startup prints the welcome text and help") {
    freshFake();
    CHECK(runCli("") == "Welcome!\nCommands: q - quit, l - list watched symbols, a - add symbol, "
                        "r - remove symbol, p - print symbol tree, h - help\n");
}

// What: h prints the help line again.
// How: input "h"; exact output.
TEST_CASE("CLI - h prints the help line") {
    freshFake();
    CHECK(runCli("h\n") == kWelcome + kHelpLine + "\n");
}

// What: q prints "quitting..." and ends the loop: nothing after it is executed.
// How: input "q h l"; only the welcome and "quitting..." are printed.
TEST_CASE("CLI - q prints quitting and stops reading input") {
    freshFake();
    CHECK(runCli("q\nh\nl\n") == kWelcome + "quitting...\n");
}

// What: l with an empty watchlist prints an empty line.
// How: input "l"; exact output.
TEST_CASE("CLI - l on an empty watchlist prints an empty line") {
    freshFake();
    CHECK(runCli("l\n") == kWelcome + "\n");
}

// What: a prints one message per add Status: OK, DUPLICATE, UNKNOWN_SYMBOL (printed with the
// "Unkown" typo -- asserted as printed), ADD_FAILED, CONNECTION_FAILED, CONNECTION_TIMEOUT.
// How: an interactive session; before each add the fake is scripted for that outcome; each
// command's output is compared exactly.
TEST_CASE("CLI - a prints the message for each add status") {
    auto& fake = freshFake();
    CliSession cli;
    fake.queueSnapshot("BTCUSDT", makeSnapshot(1, {{"100", "1"}}, {{"101", "1"}}));
    CHECK(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    CHECK(cli.run("a BTCUSDT") == "Symbol BTCUSDT already added!\n");
    fake.queueSnapshotError("FOO", unknownSymbolError());
    CHECK(cli.run("a FOO") == "Unkown symbol: FOO\n");
    fake.queueSnapshotError("ETHUSDT", restTimeoutError());
    CHECK(cli.run("a ETHUSDT") == "Symbol ETHUSDT add failed!\n");
    fake.failNextConnect(wsNetworkError());
    CHECK(cli.run("a XRPUSDT") == "Symbol XRPUSDT connection failed! Please try again...\n");
    fake.failNextWaitSubscribed("BNBUSDT", wsTimeoutError());
    CHECK(cli.run("a BNBUSDT") == "Symbol BNBUSDT connection timed-out! Please try again...\n");
    cli.finish();
    CHECK(fake.openConnections() == 0);
}

// What: r removes a watched symbol (printing "removed!" followed by an extra empty line -- a
// cosmetic defect, asserted as printed) and reports a symbol that is not watched.
// How: add, remove, remove again; exact outputs; the connection is released.
TEST_CASE("CLI - r removes a symbol or reports it is not watched") {
    auto& fake = freshFake();
    CliSession cli;
    fake.queueSnapshot("BTCUSDT", makeSnapshot(1));
    REQUIRE(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    CHECK(cli.run("r BTCUSDT") == "Symbol BTCUSDT removed!\n\n");
    CHECK(fake.openConnections() == 0);
    CHECK(cli.run("r BTCUSDT") == "Symbol BTCUSDT not in watchlist\n");
}

// What: p prints a watched symbol's book, or reports a symbol that is not watched.
// How: add from snapshot 5; compare the printed book exactly; print an unknown symbol.
TEST_CASE("CLI - p prints a book or reports an unknown symbol") {
    auto& fake = freshFake();
    CliSession cli;
    fake.queueSnapshot("BTCUSDT", makeSnapshot(5, {{"100.50000000", "1.00000000"}}, {{"101.00000000", "2.00000000"}}));
    REQUIRE(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    CHECK(cli.run("p BTCUSDT") == "BTCUSDT trees (Last Update ID):5\nbids: \nprice: 100.5 quantity: 1\n" + kSep +
                                      "asks: \nprice: 101 quantity: 2\n" + kSep);
    CHECK(cli.run("p ETHUSDT") == "Symbol ETHUSDT not in book.\n");
}

// What: l lists every watched symbol once, in any order, followed by an empty line.
// How: add BTCUSDT and ETHUSDT; compare l's lines as a set.
TEST_CASE("CLI - l lists every watched symbol") {
    auto& fake = freshFake();
    CliSession cli;
    fake.queueSnapshot("BTCUSDT", makeSnapshot(1));
    fake.queueSnapshot("ETHUSDT", makeSnapshot(1));
    REQUIRE(cli.run("a BTCUSDT a ETHUSDT") == "Symbol BTCUSDT added!\nSymbol ETHUSDT added!\n");
    CHECK(listed(cli.run("l")) == std::vector<std::string>{"BTCUSDT", "ETHUSDT"});
}

// What: a command and its symbol may be on different lines, with blank lines and indentation in
// between (whitespace-separated input, as intended).
// How: "a", "BTCUSDT" on separate lines, "p" followed by two blank lines and the symbol, "r" and
// an indented symbol; exact output.
TEST_CASE("CLI - command and symbol may be on different lines") {
    auto& fake = freshFake();
    fake.queueSnapshot("BTCUSDT", makeSnapshot(3, {{"100", "1"}}, {}));
    CHECK(runCli("a\nBTCUSDT\np\n\n\nBTCUSDT\nr\n    BTCUSDT\n") ==
          kWelcome + "Symbol BTCUSDT added!\n" + "BTCUSDT trees (Last Update ID):3\nbids: \nprice: 100 quantity: 1\n" +
              kSep + "asks: \n" + kSep + "Symbol BTCUSDT removed!\n\n");
}

// What: interactively, a command typed alone on a line waits for its symbol on a later line:
// pressing Enter after "a" or "p" prints nothing and does nothing until the symbol arrives, then
// the command runs normally (the intended whitespace-separated input, as a user experiences it).
// How: an interactive session; send "a" and Enter, check for 100 ms that nothing is printed and
// no connection is made; send a blank line and the indented symbol: the add completes. Send "p"
// and Enter, check for 100 ms that nothing is printed; the symbol then prints the book.
TEST_CASE("CLI - after a command the CLI waits for its symbol on a later line") {
    auto& fake = freshFake();
    fake.queueSnapshot("BTCUSDT", makeSnapshot(3, {{"100", "1"}}, {}));
    CliSession cli;
    const auto welcomed = cli.output().size();
    cli.send("a\n");
    CHECK(staysFalseFor([&] { return cli.output().size() > welcomed || fake.connectCalls() > 0; },
                        std::chrono::milliseconds{100}));
    cli.send("\n  BTCUSDT\n");
    REQUIRE(cli.waitForOutput("Symbol BTCUSDT added!\n"));
    const auto added = cli.output().size();
    cli.send("p\n");
    CHECK(staysFalseFor([&] { return cli.output().size() > added; }, std::chrono::milliseconds{100}));
    CHECK(cli.run("BTCUSDT") == "Symbol BTCUSDT added!\n" "BTCUSDT trees (Last Update ID):3\nbids: \nprice: 100 quantity: 1\n" +
                                    kSep + "asks: \n" + kSep);
}

// What: tabs, runs of spaces and several commands on one line are all accepted.
// How: "  \t l \t h\th  l" and "a BTCUSDT p BTCUSDT" on one line each; exact output.
TEST_CASE("CLI - tabs spaces and several commands on one line") {
    auto& fake = freshFake();
    fake.queueSnapshot("BTCUSDT", makeSnapshot(9));
    CHECK(runCli("  \t l \t h\th  l\na BTCUSDT p BTCUSDT\n") ==
          kWelcome + "\n" + kHelpLine + "\n" + kHelpLine + "\n" + "\n" + "Symbol BTCUSDT added!\n" +
              "BTCUSDT trees (Last Update ID):9\nbids: \n" + kSep + "asks: \n" + kSep);
}

// What: Windows line endings work: '\r' is whitespace to the token reader.
// How: "h", "p BTCUSDT" and "q" with CRLF endings; exact output.
TEST_CASE("CLI - Windows line endings are accepted") {
    freshFake();
    CHECK(runCli("h\r\np BTCUSDT\r\nq\r\n") ==
          kWelcome + kHelpLine + "\n" + "Symbol BTCUSDT not in book.\n" + "quitting...\n");
}

// What: commands are single lower-case letters: upper case and words are invalid commands.
// How: "A Q add quit aa help"; one "Invalid command" line per token; no connector call.
TEST_CASE("CLI - commands are case-sensitive single letters") {
    auto& fake = freshFake();
    CHECK(runCli("A\nQ\nadd\nquit\naa\nhelp\n") ==
          kWelcome + "Invalid command A\nInvalid command Q\nInvalid command add\nInvalid command quit\n"
                     "Invalid command aa\nInvalid command help\n");
    CHECK(fake.connectCalls() == 0);
}

// What: after an invalid command, the next token is read as a command, not as an argument.
// How: "add BTCUSDT" prints two "Invalid command" lines and adds nothing.
TEST_CASE("CLI - an invalid command does not consume the next token") {
    auto& fake = freshFake();
    CHECK(runCli("add BTCUSDT\n") == kWelcome + "Invalid command add\nInvalid command BTCUSDT\n");
    CHECK(fake.connectCalls() == 0);
}

// What: the token after a, r or p is always the symbol, even when it looks like a command:
// "a q" tries to add the symbol "q" and does not quit.
// How: script -1121 for "q"; input "a q" then "l"; the add fails as unknown and l still runs.
TEST_CASE("CLI - an argument that looks like a command is taken as the symbol") {
    auto& fake = freshFake();
    fake.queueSnapshotError("q", unknownSymbolError());
    CHECK(runCli("a q\nl\n") == kWelcome + "Unkown symbol: q\n" + "\n");
    CHECK(fake.logIndex("subscribe#1:q") >= 0);
}

// What: a, r or p as the last token (no symbol before end of input) prints nothing and the CLI
// exits cleanly.
// How: for each command, input "l" then the bare command with no trailing newline; the output is
// the welcome plus l's empty line; the connector is never called.
TEST_CASE("CLI - a dangling a r or p at end of input exits cleanly") {
    for (const std::string command : {"a", "r", "p"}) {
        CAPTURE(command);
        auto& fake = freshFake();
        CHECK(runCli("l\n" + command) == kWelcome + "\n");
        CHECK(fake.connectCalls() == 0);
    }
}

// What: end of input without q ends the session cleanly even with active symbols: the Book is
// destroyed and every connection released.
// How: add two symbols, then close stdin; the CLI exits and the fake has nothing open.
TEST_CASE("CLI - end of input without q shuts down cleanly") {
    auto& fake = freshFake();
    CliSession cli;
    fake.queueSnapshot("BTCUSDT", makeSnapshot(1));
    fake.queueSnapshot("ETHUSDT", makeSnapshot(1));
    REQUIRE(cli.run("a BTCUSDT a ETHUSDT") == "Symbol BTCUSDT added!\nSymbol ETHUSDT added!\n");
    cli.finish();
    CHECK(cli.exited());
    CHECK(fake.openConnections() == 0);
    CHECK(fake.liveSubscriptions() == 0);
}

// What: q with active symbols also shuts down cleanly.
// How: add a symbol, send q; the CLI prints "quitting...", exits, and releases the connection.
TEST_CASE("CLI - q with active symbols releases everything") {
    auto& fake = freshFake();
    CliSession cli;
    fake.queueSnapshot("BTCUSDT", makeSnapshot(1));
    REQUIRE(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    cli.send("q\n");
    REQUIRE(waitUntil([&] { return cli.exited(); }));
    CHECK(cli.finish().ends_with("\nquitting...\n"));
    CHECK(fake.openConnections() == 0);
}

// What: the symbol is passed to the Book exactly as typed (no upper-casing): a lowercase symbol
// fails with the generic "add failed" (Binance answers -1100). Characterizes the current design.
// How: script -1100 for "btcusdt"; input "a btcusdt"; exact output; the fake saw "btcusdt".
TEST_CASE("CLI - symbol is passed verbatim") {
    auto& fake = freshFake();
    fake.queueSnapshotError("btcusdt", badRequestError(-1100, "Illegal characters found in parameter 'symbol'."));
    CHECK(runCli("a btcusdt\n") == kWelcome + "Symbol btcusdt add failed!\n");
    CHECK(fake.logIndex("subscribe#1:btcusdt") >= 0);
}

// What: when a symbol's worker fails, its message appears on the CLI's output by itself; p then
// shows "symbol terminated"; a adds the symbol back from a fresh snapshot.
// How: add BTCUSDT; the fake delivers an event with a 3-field row; wait for the failure line;
// p, then a with snapshot 200 scripted, then p again (parsed: ID 200).
TEST_CASE("CLI - worker failure is reported and the symbol can be added back") {
    auto& fake = freshFake();
    CliSession cli;
    fake.queueSnapshot("BTCUSDT", makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    REQUIRE(fake.emit("BTCUSDT", makeEvent(101, 101, {{"100", "1", "1"}}, {})));
    REQUIRE(cli.waitForOutput("BTCUSDT malformed price level try adding back symbol.\n"));
    CHECK(cli.run("") == "BTCUSDT malformed price level try adding back symbol.\n");
    CHECK(cli.run("p BTCUSDT") == "symbol terminated\n");
    fake.queueSnapshot("BTCUSDT", makeSnapshot(200, {{"90", "1"}}, {}));
    CHECK(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    const auto printed = parsePrintedBooks(cli.run("p BTCUSDT"));
    REQUIRE(printed.size() == 1);
    CHECK(printed[0].lastUpdateID == 200);
    CHECK(printed[0].bids == LevelList{{"90", "1"}});
}

// What: a long session with many commands stays correct from start to end.
// How: add 20 symbols, list them, print each, remove each, list again; every output is checked
// (lists as sets); all connections are released at the end.
TEST_CASE("CLI - long session with many commands") {
    auto& fake = freshFake();
    CliSession cli;
    std::vector<std::string> symbols;
    for (int i = 0; i < 20; ++i) symbols.push_back("SYM" + std::to_string(100 + i) + "USDT");
    for (const auto& symbol : symbols) {
        fake.queueSnapshot(symbol, makeSnapshot(7, {{"1", "1"}}, {}));
        CHECK(cli.run("a " + symbol) == "Symbol " + symbol + " added!\n");
    }
    auto sorted = symbols;
    std::sort(sorted.begin(), sorted.end());
    CHECK(listed(cli.run("l")) == sorted);
    for (const auto& symbol : symbols) {
        CHECK(cli.run("p " + symbol) ==
              symbol + " trees (Last Update ID):7\nbids: \nprice: 1 quantity: 1\n" + kSep + "asks: \n" + kSep);
    }
    for (const auto& symbol : symbols) CHECK(cli.run("r " + symbol) == "Symbol " + symbol + " removed!\n\n");
    CHECK(cli.run("l") == "\n");
    CHECK(fake.openConnections() == 0);
}

// What: `-l <limit>` sets the depth limit -- the price levels per side of every order book
// snapshot -- to 100 or 5000; without it the CLI sets the default, 100; given twice, the last one
// counts. The CLI then runs as usual.
// How: run the CLI with each argument list and "q" as input: exit status 0, the usual output,
// nothing on stderr, and the process-wide fake connector was given the expected limit.
TEST_CASE("CLI - the -l option sets the snapshot depth limit") {
    struct Case {
        std::vector<std::string> args;
        int limit;
    };
    const std::vector<Case> cases{
        {{}, 100},
        {{"-l", "100"}, 100},
        {{"-l", "5000"}, 5000},
        {{"-l", "100", "-l", "5000"}, 5000},
        {{"-l", "5000", "-l", "100"}, 100},
    };
    for (const auto& c : cases) {
        CAPTURE(joined(c.args));
        auto& fake = freshFake();
        const auto run = runCliWithArgs(c.args, "q\n");
        CHECK(run.status == 0);
        CHECK(run.out == kWelcome + "quitting...\n");
        CHECK(run.err == "");
        REQUIRE(fake.depthLimit().has_value());
        CHECK(*fake.depthLimit() == c.limit);
    }
}

// What: the limit given with -l is set on the connector before the CLI starts, so it applies
// from the first order book snapshot on.
// How: run with "-l 5000" and "a BTCUSDT", "p BTCUSDT", "q" (snapshot 7 scripted); the symbol is
// added and printed, the CLI exits with status 0, and in the fake's call log the last
// "depthLimit:" entry before "snapshot:BTCUSDT" is "depthLimit:5000" (and 5000 is still set).
TEST_CASE("CLI - the depth limit is set before the first snapshot request") {
    auto& fake = freshFake();
    fake.queueSnapshot("BTCUSDT", makeSnapshot(7, {{"100", "1"}}, {{"101", "2"}}));
    const auto run = runCliWithArgs({"-l", "5000"}, "a BTCUSDT\np BTCUSDT\nq\n");
    CHECK(run.status == 0);
    CHECK(run.out == kWelcome + "Symbol BTCUSDT added!\n" + "BTCUSDT trees (Last Update ID):7\nbids: \nprice: 100 quantity: 1\n" +
                         kSep + "asks: \nprice: 101 quantity: 2\n" + kSep + "quitting...\n");
    // The last limit set before the snapshot request must be 5000 (not only the first one).
    const auto log = fake.log();
    const auto snapshot = std::find(log.begin(), log.end(), std::string("snapshot:BTCUSDT"));
    REQUIRE(snapshot != log.end());
    const auto lastLimit = std::find_if(std::make_reverse_iterator(snapshot), log.rend(),
                                        [](const std::string& entry) { return entry.starts_with("depthLimit:"); });
    REQUIRE(lastLimit != log.rend());
    CHECK(*lastLimit == "depthLimit:5000");
    REQUIRE(fake.depthLimit().has_value());
    CHECK(*fake.depthLimit() == 5000);
    CHECK(fake.openConnections() == 0);
}

// What: -L sets the logger's minimum level from a single letter, in either case; the default
// is Debug, the last occurrence wins, and -L can be combined with -l in either order.
// How: run with each argument list, verify the actual connector logger's level and the fake's
// depth limit, and check the normal CLI output and exit status.
TEST_CASE("CLI - the -L option sets the logger level") {
    using common::LogLevel;
    RestoreLogLevel restore;
    struct Case {
        std::vector<std::string> args;
        LogLevel level;
        int limit = 100;
    };
    const std::vector<Case> cases{
        {{}, LogLevel::Debug},
        {{"-L", "d"}, LogLevel::Debug},
        {{"-L", "D"}, LogLevel::Debug},
        {{"-L", "i"}, LogLevel::Info},
        {{"-L", "I"}, LogLevel::Info},
        {{"-L", "w"}, LogLevel::Warn},
        {{"-L", "W"}, LogLevel::Warn},
        {{"-L", "e"}, LogLevel::Error},
        {{"-L", "E"}, LogLevel::Error},
        {{"-L", "n"}, LogLevel::None},
        {{"-L", "N"}, LogLevel::None},
        {{"-L", "n", "-L", "i"}, LogLevel::Info},
        {{"-L", "e", "-l", "5000"}, LogLevel::Error, 5000},
        {{"-l", "5000", "-L", "W"}, LogLevel::Warn, 5000},
    };
    for (const auto& c : cases) {
        CAPTURE(joined(c.args));
        auto& fake = freshFake();
        // Start at a different level, so a missing set_level() call cannot pass by accident.
        common::Logger::set_level(c.level == LogLevel::Debug ? LogLevel::None : LogLevel::Debug);
        const auto run = runCliWithArgs(c.args, "q\n");
        CHECK(run.status == 0);
        CHECK(run.out == kWelcome + "quitting...\n");
        CHECK(run.err.empty());
        CHECK(common::Logger::level() == c.level);
        REQUIRE(fake.depthLimit().has_value());
        CHECK(*fake.depthLimit() == c.limit);
    }
}

// What: invalid command-line arguments are rejected before anything starts: the CLI prints the
// problem and the usage to stdout (no welcome; its input is never read), nothing to stderr,
// leaves the connector's depth limit and the process-wide logger unchanged, and exits with
// status 1. Options are case-sensitive: -l configures depth, -L configures the logger.
// How: for each invalid argument list, run with "h" as input and compare the exit status, stdout
// (exactly), stderr (empty), the fake's depth limit (never set), and the logger's original level.
TEST_CASE("CLI - invalid arguments print the usage and exit with status 1") {
    RestoreLogLevel restore;
    struct Case {
        std::vector<std::string> args;
        std::string problem;
    };
    const std::vector<Case> cases{
        {{"-l"}, "Missing limit after -l"},
        {{"-l", "100", "-l"}, "Missing limit after -l"},
        {{"-l", "50"}, "Invalid limit: 50 (must be 100 or 5000)"},
        {{"-l", "1000"}, "Invalid limit: 1000 (must be 100 or 5000)"},
        {{"-l", "0100"}, "Invalid limit: 0100 (must be 100 or 5000)"},
        {{"-l", "5000.0"}, "Invalid limit: 5000.0 (must be 100 or 5000)"},
        {{"-l", "abc"}, "Invalid limit: abc (must be 100 or 5000)"},
        {{"-l", ""}, "Invalid limit:  (must be 100 or 5000)"},
        {{"-l", "5000", "extra"}, "Unknown argument: extra"},
        {{"5000"}, "Unknown argument: 5000"},
        {{"-L"}, "Missing level after -L"},
        {{"-L", "i", "-L"}, "Missing level after -L"},
        {{"-L", ""}, "Invalid log level:  (must be d, i, w, e or n)"},
        {{"-L", "x"}, "Invalid log level: x (must be d, i, w, e or n)"},
        {{"-L", "debug"}, "Invalid log level: debug (must be d, i, w, e or n)"},
        {{"-L", "100"}, "Invalid log level: 100 (must be d, i, w, e or n)"},
        {{"-L", "i", "-l", "50"}, "Invalid limit: 50 (must be 100 or 5000)"},
        {{"-L", "w", "extra"}, "Unknown argument: extra"},
        {{"-l", "5000", "-L", "x"}, "Invalid log level: x (must be d, i, w, e or n)"},
        {{"--limit", "100"}, "Unknown argument: --limit"},
        {{"-x"}, "Unknown argument: -x"},
    };
    for (const auto& c : cases) {
        CAPTURE(joined(c.args));
        auto& fake = freshFake();
        common::Logger::set_level(common::LogLevel::None);
        const auto run = runCliWithArgs(c.args, "h\n");
        CHECK(run.status == 1);
        CHECK(run.out == c.problem + "\n" + kUsage);
        CHECK(run.err == "");
        CHECK_FALSE(fake.depthLimit().has_value());
        CHECK(common::Logger::level() == common::LogLevel::None);
    }
}

}
