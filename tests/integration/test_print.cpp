// Printing (assignment section 10): Book::printSymbolTree and Book::printSymbols, compared as
// exact text. Output format of one book:
//   <SYMBOL> trees (Last Update ID):<id>
//   bids:                                   (with a trailing space)
//   price: <p> quantity: <q>                (one line per level, best first)
//   =============================
//   asks:
//   price: <p> quantity: <q>
//   =============================
// The watchlist is an unordered_map, so printSymbols' order is unspecified and compared as a set.
#include "BookTestAccess.h"
#include "FakeConnector.h"
#include "TestHelpers.h"
#include "doctest.h"

#include <algorithm>
#include <string>
#include <vector>

using namespace clobtest;

namespace {

const std::string kSep = "=============================\n";

// The symbol lines of printSymbols' output, sorted, after checking its framing (one line per
// symbol, then one empty line).
std::vector<std::string> listedSymbols(const std::string& output) {
    auto lines = splitLines(output);
    REQUIRE_FALSE(lines.empty());
    CHECK(lines.back().empty());
    CHECK(output.size() >= 1);
    CHECK(output.back() == '\n');
    lines.pop_back();
    std::sort(lines.begin(), lines.end());
    return lines;
}

}

TEST_SUITE("integration") {

// What: the exact text printed for a book: header with the update ID, bids best (highest) first,
// asks best (lowest) first, numbers in canonical form, separators.
// How: snapshot 42 with Binance-style numbers; compare the whole output as one string.
TEST_CASE("Print - printSymbolTree prints the exact format") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    fake.queueSnapshot("BTCUSDT", makeSnapshot(42, {{"99.50000000", "2.50000000"}, {"100.10000000", "1.00000000"}},
                                               {{"102.25000000", "3.00000000"}, {"101.00000000", "0.10000000"}}));
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    book.printSymbolTree("BTCUSDT");
    CHECK(out.str() == "BTCUSDT trees (Last Update ID):42\n"
                       "bids: \n"
                       "price: 100.1 quantity: 1\n"
                       "price: 99.5 quantity: 2.5\n" +
                           kSep +
                           "asks: \n"
                           "price: 101 quantity: 0.1\n"
                           "price: 102.25 quantity: 3\n" +
                           kSep);
}

// What: a book with no levels prints its header, empty sides and both separators.
// How: snapshot 7 with empty bids and asks; compare exactly.
TEST_CASE("Print - empty sides print only headers and separators") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    fake.queueSnapshot("ETHUSDT", makeSnapshot(7));
    REQUIRE(book.addSymbol("ETHUSDT") == OK);
    book.printSymbolTree("ETHUSDT");
    CHECK(out.str() == "ETHUSDT trees (Last Update ID):7\nbids: \n" + kSep + "asks: \n" + kSep);
}

// What: printing a symbol that is not watched says so.
// How: print XRPUSDT on an empty Book.
TEST_CASE("Print - unknown symbol is reported") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    book.printSymbolTree("XRPUSDT");
    CHECK(out.str() == "Symbol XRPUSDT not in book.\n");
}

// What: printing a terminated symbol prints only "symbol terminated", without the symbol's name
// (characterizes the current design) and without its stale book.
// How: terminate the worker with a malformed event, wait for its failure line, then print.
TEST_CASE("Print - terminated symbol prints a marker (current design)") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    fake.queueSnapshot("BTCUSDT", makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    REQUIRE(fake.emit("BTCUSDT", makeEvent(101, 101, {{"100", "x"}}, {})));
    REQUIRE(BookTestAccess::waitForTerminated(book, "BTCUSDT"));
    REQUIRE(out.waitFor("try adding back symbol.\n"));
    out.clear();
    book.printSymbolTree("BTCUSDT");
    CHECK(out.str() == "symbol terminated\n");
}

// What: the print shows the book after the applied events, with their last update ID.
// How: snapshot 10, events 11 (bid 100 -> 3, new ask 101.5/2) and [12,13] (ask 101 removed);
// wait for ID 13; compare the exact output.
TEST_CASE("Print - printed book follows applied events") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    fake.queueSnapshot("BTCUSDT", makeSnapshot(10, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    REQUIRE(fake.emit("BTCUSDT", makeEvent(11, 11, {{"100", "3"}}, {{"101.5", "2"}})));
    REQUIRE(fake.emit("BTCUSDT", makeEvent(12, 13, {}, {{"101", "0"}})));
    REQUIRE(BookTestAccess::waitForLastUpdateID(book, "BTCUSDT", 13));
    book.printSymbolTree("BTCUSDT");
    CHECK(out.str() == "BTCUSDT trees (Last Update ID):13\nbids: \nprice: 100 quantity: 3\n" + kSep +
                           "asks: \nprice: 101.5 quantity: 2\n" + kSep);
}

// What: printSymbols prints each watched symbol once on its own line, then an empty line; with
// no symbols just the empty line; removed symbols disappear. Order is unspecified.
// How: print empty; add three symbols and print; remove one and print; compare the line sets.
TEST_CASE("Print - printSymbols lists each watched symbol once in any order") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    book.printSymbols();
    CHECK(out.str() == "\n");

    for (const std::string symbol : {"BTCUSDT", "ETHUSDT", "BNBUSDT"}) {
        fake.queueSnapshot(symbol, makeSnapshot(1));
        REQUIRE(book.addSymbol(symbol) == OK);
    }
    out.clear();
    book.printSymbols();
    CHECK(listedSymbols(out.str()) == std::vector<std::string>{"BNBUSDT", "BTCUSDT", "ETHUSDT"});

    REQUIRE(book.removeSymbol("ETHUSDT") == OK);
    out.clear();
    book.printSymbols();
    CHECK(listedSymbols(out.str()) == std::vector<std::string>{"BNBUSDT", "BTCUSDT"});
}

// What: a terminated symbol is still listed by printSymbols, with no indication that it is
// terminated (characterizes the current design).
// How: terminate BTCUSDT's worker; printSymbols still prints "BTCUSDT".
TEST_CASE("Print - terminated symbols are still listed (current design)") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    fake.queueSnapshot("BTCUSDT", makeSnapshot(100, {{"100", "1"}}, {{"101", "1"}}));
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    REQUIRE(fake.emit("BTCUSDT", makeEvent(101, 101, {{"100", "1", "1"}}, {})));
    REQUIRE(BookTestAccess::waitForTerminated(book, "BTCUSDT"));
    REQUIRE(out.waitFor("try adding back symbol.\n"));
    out.clear();
    book.printSymbols();
    CHECK(out.str() == "BTCUSDT\n\n");
}

// What: a deep book prints every level, in order, on both sides.
// How: snapshot with 1000 bids (prices 1..1000) and 1000 asks (1001..2000), given in scrambled
// order; parse the printout and compare with the lists built independently in the test.
TEST_CASE("Print - large book prints every level in order") {
    FakeConnector fake;
    CoutCapture out;
    Book book(fake);
    Levels bids, asks;
    for (int i = 0; i < 1000; ++i) {
        const int p = (i * 7919) % 1000 + 1;   // a permutation of 1..1000
        bids.push_back({std::to_string(p) + ".00000000", "1.00000000"});
        asks.push_back({std::to_string(p + 1000), "2"});
    }
    fake.queueSnapshot("BTCUSDT", makeSnapshot(5, bids, asks));
    REQUIRE(book.addSymbol("BTCUSDT") == OK);
    book.printSymbolTree("BTCUSDT");

    LevelList expectedBids, expectedAsks;
    for (int p = 1000; p >= 1; --p) expectedBids.emplace_back(std::to_string(p), "1");
    for (int p = 1001; p <= 2000; ++p) expectedAsks.emplace_back(std::to_string(p), "2");
    const auto printed = parsePrintedBooks(out.str());
    REQUIRE(printed.size() == 1);
    CHECK(printed[0].lastUpdateID == 5);
    CHECK(printed[0].bids == expectedBids);
    CHECK(printed[0].asks == expectedAsks);
}

}
