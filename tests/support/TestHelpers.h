#pragma once
// Shared test helpers: data builders, book-state snapshots, bounded waiting, stdout capture.
#include "Book.h"
#include "doctest.h"

#include <chrono>
#include <cstdint>
#include <functional>
#include <iosfwd>
#include <mutex>
#include <sstream>
#include <streambuf>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace clobtest {

using DepthEvent = binance::spot::websocket_streams::DiffBookDepthResponse;
using DepthSnapshot = binance::spot::rest_api::DepthResponse;

// One price level as {price, quantity} in canonical decimal form, i.e. Decimal::str():
// no trailing fractional zeros, no trailing '.', no leading zeros ("100.10" -> "100.1",
// "2.000" -> "2", "0.500" -> "0.5").
using Level = std::pair<std::string, std::string>;
using LevelList = std::vector<Level>;

// A consistent copy of one symbol's book. bids: best (highest) first; asks: best (lowest) first.
struct BookState {
    LevelList bids;
    LevelList asks;
    std::int64_t lastUpdateID = 0;
    bool operator==(const BookState&) const = default;
};
std::ostream& operator<<(std::ostream& os, const BookState& state);
std::string toString(const LevelList& levels);

// Tree contents in iteration order, as canonical strings.
LevelList levelsOf(const BidTree& tree);
LevelList levelsOf(const AskTree& tree);

// ---- Builders ----------------------------------------------------------------------------
// Rows are raw [price, quantity] strings, exactly as Binance sends them, e.g. {{"100.10", "1.5"}}.

// A depthUpdate event with U = firstUpdateId and u = finalUpdateId. Empty bids/asks give
// present-but-empty "b"/"a" arrays (Binance always sends both).
DepthEvent makeEvent(std::int64_t firstUpdateId, std::int64_t finalUpdateId,
                     Levels bids = {}, Levels asks = {}, const std::string& symbol = "BTCUSDT");
// A REST depth snapshot with all three fields present.
DepthSnapshot makeSnapshot(std::int64_t lastUpdateId, Levels bids = {}, Levels asks = {});

// The decoders binance-connector-cpp itself uses (boost::json::value_to), for payloads written
// as Binance JSON. Throw if the text is not valid JSON or does not decode.
DepthEvent eventFromJson(std::string_view json);
DepthSnapshot snapshotFromJson(std::string_view json);
std::string toJson(const DepthEvent& event);

// ---- Time --------------------------------------------------------------------------------
// Every timeout below is multiplied by the CLOB_TEST_TIMEOUT_SCALE environment variable
// (default 1; the sanitizer builds set it), so slow builds do not fail on time.
double timeoutScale();
std::chrono::milliseconds scaled(std::chrono::milliseconds base);
inline constexpr std::chrono::milliseconds kDefaultTimeout{5000};

// Polls `predicate` until it holds (returns true at once) or `timeout` (scaled) passes
// (returns false). Bounded waiting for a condition, never a sleep that is "long enough".
bool waitUntil(const std::function<bool()>& predicate,
               std::chrono::milliseconds timeout = kDefaultTimeout);

// Checks that `predicate` stays false for `window` (e.g. that a blocked call stays blocked).
// Can only give a false pass on a slow machine, never a false failure.
bool staysFalseFor(const std::function<bool()>& predicate, std::chrono::milliseconds window);

// Runs `fn` on its own thread and waits up to `timeout` (scaled). If it has not finished by
// then, reports `what` as hung and terminates the process (a hung thread cannot be recovered;
// CTest records the failure). Rethrows an exception thrown by `fn`.
void runWithDeadline(const std::string& what, std::chrono::milliseconds timeout,
                     const std::function<void()>& fn);

// ---- std::cout capture ---------------------------------------------------------------------
// A string streambuf whose writes are serialized by a mutex. A symbol's worker thread prints
// when it fails ("<SYMBOL> <error> try adding back symbol."), possibly while the control thread
// prints, so a captured std::cout must accept writes from several threads (as the real
// std::cout does).
class SyncStringBuf : public std::streambuf {
    public:
        std::string str() const;
        void clear();

    protected:
        int_type overflow(int_type ch) override;
        std::streamsize xsputn(const char* s, std::streamsize n) override;

    private:
        mutable std::mutex mutex_;
        std::string data_;
};

// Redirects std::cout for its lifetime.
// Create it BEFORE the Book whose output it captures and destroy it AFTER that Book (declare it
// first): replacing std::cout's buffer is not synchronized with worker threads that print.
class CoutCapture {
    public:
        CoutCapture();
        ~CoutCapture();
        CoutCapture(const CoutCapture&) = delete;
        CoutCapture& operator=(const CoutCapture&) = delete;
        std::string str() const;
        void clear();
        // Waits (bounded) until the captured output contains `text`.
        bool waitFor(const std::string& text, std::chrono::milliseconds timeout = kDefaultTimeout) const;

    private:
        SyncStringBuf buffer_;
        std::streambuf* previous_;
};

// Number of non-overlapping occurrences of `needle` in `haystack`.
std::size_t countOccurrences(const std::string& haystack, const std::string& needle);

// ---- Parsing Book's printed output ----------------------------------------------------------
// One block printed by Book::printSymbolTree:
//   <SYMBOL> trees (Last Update ID):<id>
//   bids:
//   price: <p> quantity: <q>          (one line per level)
//   =============================
//   asks:
//   price: <p> quantity: <q>
//   =============================
struct PrintedBook {
    std::string symbol;
    std::int64_t lastUpdateID = 0;
    LevelList bids;
    LevelList asks;
};
// Every block in `output`, in order. Lines that are not part of a block are ignored.
// Fails the current test (CHECK) on a malformed block.
std::vector<PrintedBook> parsePrintedBooks(const std::string& output);
// The lines of `output` (without '\n').
std::vector<std::string> splitLines(const std::string& output);

}

namespace doctest {
template <> struct StringMaker<clobtest::LevelList> {
    static String convert(const clobtest::LevelList& levels) {
        return clobtest::toString(levels).c_str();
    }
};
template <> struct StringMaker<clobtest::BookState> {
    static String convert(const clobtest::BookState& state) {
        std::ostringstream os;
        os << state;
        return os.str().c_str();
    }
};
}
