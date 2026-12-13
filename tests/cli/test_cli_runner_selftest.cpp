// Self-tests of the in-process CLI harness (cli/CliRunner.h). If these fail, the failures of the
// CLI and E2E tests say nothing about main.cpp or Book.
#include "CliRunner.h"
#include "FakeDefaultConnector.h"
#include "TestHelpers.h"
#include "doctest.h"

using namespace clobtest;

TEST_SUITE("support") {

// What: runCli feeds stdin and returns the CLI's complete stdout.
// How: run "h" then "q" and compare the exact output, welcome text included.
TEST_CASE("Support - CLI runner returns the complete output of a whole session") {
    defaultFakeConnector().reset();
    CHECK(runCli("h\nq\n") == kWelcome + kHelpLine + "\nquitting...\n");
}

// What: CliSession::run returns exactly the output of the commands it sends, and the session
// ends cleanly at EOF.
// How: two run() calls, each compared exactly, then finish().
TEST_CASE("Support - CLI session run returns the output of each command batch") {
    defaultFakeConnector().reset();
    CliSession cli;
    CHECK(cli.run("l") == "\n");
    CHECK(cli.run("p BTCUSDT") == "Symbol BTCUSDT not in book.\n");
    const auto all = cli.finish();
    CHECK(cli.exited());
    CHECK(all.rfind(kWelcome, 0) == 0);
}

// What: the CLI thread (control thread) and the test thread (user + network) cooperate: an `a`
// command reaches the fake, and events emitted by the test reach the book the CLI prints.
// How: script a snapshot, add the symbol through the CLI, emit one event, and print until the
// printed book shows it (bounded).
TEST_CASE("Support - CLI session drives a book through the default fake connector") {
    auto& fake = defaultFakeConnector();
    fake.reset();
    fake.queueSnapshot("BTCUSDT", makeSnapshot(10, {{"100", "1"}}, {{"101", "1"}}));
    CliSession cli;
    CHECK(cli.run("a BTCUSDT") == "Symbol BTCUSDT added!\n");
    REQUIRE(fake.emit("BTCUSDT", makeEvent(11, 11, {{"100", "2"}}, {})));
    std::vector<PrintedBook> books;
    CHECK(waitUntil([&] {
        books = parsePrintedBooks(cli.run("p BTCUSDT"));
        return books.size() == 1 && books[0].lastUpdateID == 11;
    }));
    REQUIRE(books.size() == 1);
    CHECK(books[0].bids == LevelList{{"100", "2"}});
    CHECK(books[0].asks == LevelList{{"101", "1"}});
    cli.finish();
    CHECK(fake.openConnections() == 0);
}

}
