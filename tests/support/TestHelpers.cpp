#include "TestHelpers.h"

#include <boost/json.hpp>

#include <cstdio>
#include <cstdlib>
#include <future>
#include <iostream>
#include <regex>
#include <thread>

namespace clobtest {

// ---- State ---------------------------------------------------------------------------------

std::string toString(const LevelList& levels) {
    std::string out = "[";
    for (std::size_t i = 0; i < levels.size(); ++i) {
        if (i) out += ", ";
        out += "{" + levels[i].first + ", " + levels[i].second + "}";
    }
    return out + "]";
}

std::ostream& operator<<(std::ostream& os, const BookState& state) {
    return os << "{lastUpdateID: " << state.lastUpdateID << ", bids: " << toString(state.bids)
              << ", asks: " << toString(state.asks) << "}";
}

namespace {
    template <class Tree> LevelList levelsOfTree(const Tree& tree) {
        LevelList levels;
        for (const auto& [price, quantity] : tree) levels.emplace_back(price.str(), quantity.str());
        return levels;
    }
}

LevelList levelsOf(const BidTree& tree) { return levelsOfTree(tree); }
LevelList levelsOf(const AskTree& tree) { return levelsOfTree(tree); }

// ---- Builders ------------------------------------------------------------------------------

DepthEvent makeEvent(std::int64_t firstUpdateId, std::int64_t finalUpdateId, Levels bids, Levels asks,
                     const std::string& symbol) {
    DepthEvent event;
    event.e = "depthUpdate";
    // Event time (ms): any plausible value; not read by the order book. The modulo keeps it from
    // overflowing for update IDs near the int64 maximum.
    event.e_uppercase = 1'700'000'000'000 + finalUpdateId % 1'000'000'000;
    event.s = symbol;
    event.u_uppercase = firstUpdateId;
    event.u = finalUpdateId;
    event.b = std::move(bids);
    event.a = std::move(asks);
    return event;
}

DepthSnapshot makeSnapshot(std::int64_t lastUpdateId, Levels bids, Levels asks) {
    DepthSnapshot snapshot;
    snapshot.last_update_id = lastUpdateId;
    snapshot.bids = std::move(bids);
    snapshot.asks = std::move(asks);
    return snapshot;
}

DepthEvent eventFromJson(std::string_view json) {
    return boost::json::value_to<DepthEvent>(boost::json::parse(json));
}

DepthSnapshot snapshotFromJson(std::string_view json) {
    return boost::json::value_to<DepthSnapshot>(boost::json::parse(json));
}

std::string toJson(const DepthEvent& event) {
    return boost::json::serialize(boost::json::value_from(event));
}

// ---- Time ----------------------------------------------------------------------------------

double timeoutScale() {
    static const double scale = [] {
        const char* value = std::getenv("CLOB_TEST_TIMEOUT_SCALE");
        if (!value) return 1.0;
        try {
            const double parsed = std::stod(value);
            return parsed >= 1.0 ? parsed : 1.0;
        } catch (...) {
            return 1.0;
        }
    }();
    return scale;
}

std::chrono::milliseconds scaled(std::chrono::milliseconds base) {
    return std::chrono::milliseconds{static_cast<std::int64_t>(base.count() * timeoutScale())};
}

bool waitUntil(const std::function<bool()>& predicate, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + scaled(timeout);
    while (true) {
        if (predicate()) return true;
        if (std::chrono::steady_clock::now() >= deadline) return predicate();
        std::this_thread::sleep_for(std::chrono::microseconds{200});
    }
}

bool staysFalseFor(const std::function<bool()>& predicate, std::chrono::milliseconds window) {
    const auto deadline = std::chrono::steady_clock::now() + window;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) return false;
        std::this_thread::sleep_for(std::chrono::microseconds{500});
    }
    return !predicate();
}

void runWithDeadline(const std::string& what, std::chrono::milliseconds timeout,
                     const std::function<void()>& fn) {
    std::packaged_task<void()> task(fn);
    auto done = task.get_future();
    std::thread runner(std::move(task));
    if (done.wait_for(scaled(timeout)) != std::future_status::ready) {
        std::fprintf(stderr,
                     "\n[clobtest] DEADLOCK/HANG: '%s' did not finish within %lld ms; "
                     "terminating the test process.\n",
                     what.c_str(), static_cast<long long>(scaled(timeout).count()));
        std::fflush(stderr);
        std::fflush(stdout);
        std::_Exit(3);
    }
    runner.join();
    done.get();   // rethrows
}

// ---- std::cout capture -----------------------------------------------------------------------

std::string SyncStringBuf::str() const {
    std::lock_guard lock(mutex_);
    return data_;
}

void SyncStringBuf::clear() {
    std::lock_guard lock(mutex_);
    data_.clear();
}

SyncStringBuf::int_type SyncStringBuf::overflow(int_type ch) {
    if (traits_type::eq_int_type(ch, traits_type::eof())) return traits_type::not_eof(ch);
    std::lock_guard lock(mutex_);
    data_.push_back(traits_type::to_char_type(ch));
    return ch;
}

std::streamsize SyncStringBuf::xsputn(const char* s, std::streamsize n) {
    std::lock_guard lock(mutex_);
    data_.append(s, static_cast<std::size_t>(n));
    return n;
}

CoutCapture::CoutCapture() : previous_(std::cout.rdbuf(&buffer_)) {}

CoutCapture::~CoutCapture() { std::cout.rdbuf(previous_); }

std::string CoutCapture::str() const { return buffer_.str(); }

void CoutCapture::clear() { buffer_.clear(); }

bool CoutCapture::waitFor(const std::string& text, std::chrono::milliseconds timeout) const {
    return waitUntil([&] { return buffer_.str().find(text) != std::string::npos; }, timeout);
}

std::size_t countOccurrences(const std::string& haystack, const std::string& needle) {
    if (needle.empty()) return 0;
    std::size_t count = 0;
    for (auto pos = haystack.find(needle); pos != std::string::npos;
         pos = haystack.find(needle, pos + needle.size())) {
        ++count;
    }
    return count;
}

// ---- Printed output ----------------------------------------------------------------------------

std::vector<std::string> splitLines(const std::string& output) {
    std::vector<std::string> lines;
    std::string line;
    std::istringstream in(output);
    while (std::getline(in, line)) lines.push_back(line);
    return lines;
}

std::vector<PrintedBook> parsePrintedBooks(const std::string& output) {
    static const std::regex header(R"(^(\S+) trees \(Last Update ID\):(-?\d+)$)");
    static const std::regex level(R"(^price: (\S+) quantity: (\S+)$)");
    const std::string separator = "=============================";

    // Assertions are made only on failure (FAIL_CHECK): a large book has thousands of lines.
    const auto lines = splitLines(output);
    std::vector<PrintedBook> books;
    for (std::size_t i = 0; i < lines.size(); ++i) {
        std::smatch match;
        if (!std::regex_match(lines[i], match, header)) continue;
        PrintedBook book;
        book.symbol = match[1];
        book.lastUpdateID = std::stoll(match[2]);
        std::size_t j = i + 1;
        auto readSide = [&](const std::string& title, LevelList& into) {
            if (j < lines.size() && lines[j] == title) {
                ++j;
            } else {
                FAIL_CHECK("expected '" << title << "' line");
            }
            while (j < lines.size() && lines[j] != separator) {
                std::smatch levelMatch;
                if (std::regex_match(lines[j], levelMatch, level)) {
                    into.emplace_back(levelMatch[1], levelMatch[2]);
                } else {
                    FAIL_CHECK("malformed level line: '" << lines[j] << "'");
                }
                ++j;
            }
            if (j < lines.size()) {
                ++j;
            } else {
                FAIL_CHECK("missing separator after " << title);
            }
        };
        readSide("bids: ", book.bids);
        readSide("asks: ", book.asks);
        books.push_back(std::move(book));
        i = j - 1;
    }
    return books;
}

}
