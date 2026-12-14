#pragma once
// Runs main.cpp's main() in process (cli/cli_main.cpp) with scripted stdin and captured stdout
// (CliSession, runCli), or with command-line arguments, capturing stdout, stderr and the exit
// status (runCliWithArgs). The CLI's `Book bk = {};` uses defaultConnector(), i.e. the
// process-wide fake (clobtest::defaultFakeConnector()): script it before sending `a` commands.
//
// std::cin, std::cout and std::cerr are process-wide, so only one CLI run (a CliSession or a
// runCliWithArgs call) may be active at a time.
#include "TestHelpers.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <streambuf>
#include <string>
#include <thread>
#include <vector>

namespace clobtest {

// The CLI's help line, printed at startup and for every `h` command.
inline const std::string kHelpLine =
    "Commands: q - quit, l - list watched symbols, a - add symbol, r - remove symbol, "
    "p - print symbol tree, h - help";
// What the CLI prints at startup.
inline const std::string kWelcome = "Welcome!\n" + kHelpLine + "\n";
// What the CLI prints to stdout, after the problem, when its command-line arguments are invalid.
inline const std::string kUsage =
    "Usage: clob [-l <limit>] [-L <level>]\n"
    "  -l <limit>  price levels per side in each order book snapshot: 100 (default) or 5000\n"
    "  -L <level>  log level: d=Debug (default), i=Info, w=Warn, e=Error, n=None (case-insensitive)\n";

// stdin for the CLI: a reader blocks until text is appended or the input is closed (EOF).
class BlockingInputBuf : public std::streambuf {
    public:
        void append(const std::string& text);
        void close();

    protected:
        int_type underflow() override;

    private:
        std::mutex mutex_;
        std::condition_variable changed_;
        std::string pending_;     // appended, not yet handed to the reader
        std::string current_;     // the reader's get area
        bool closed_ = false;
};

// An interactive CLI session. main.cpp's loop runs on its own thread -- the control thread,
// the only one that calls Book -- while the test thread plays the user (send/run) and the
// network (the fake connector's emit()).
class CliSession {
    public:
        CliSession();                    // starts the CLI
        ~CliSession();                   // finish() if not done yet
        CliSession(const CliSession&) = delete;
        CliSession& operator=(const CliSession&) = delete;

        // Appends raw text to the CLI's stdin (whitespace-separated tokens, as typed).
        void send(const std::string& text);

        // Sends `commands` followed by a unique unknown token ("__clobtest_sync_<n>__"), waits
        // (bounded) until the CLI answers that token with "Invalid command __clobtest_sync_<n>__",
        // and returns everything printed in between, i.e. the complete output of `commands`
        // (the CLI handles its input in order). `commands` must be complete commands that do not
        // quit; a worker's asynchronous failure message may also appear in the result.
        // run("") returns whatever was printed since the previous call. Fails the test (CHECK)
        // on timeout.
        std::string run(const std::string& commands, std::chrono::milliseconds timeout = kDefaultTimeout);

        // Everything the CLI has printed so far.
        std::string output() const;
        // Waits (bounded) until the output contains `text`.
        bool waitForOutput(const std::string& text, std::chrono::milliseconds timeout = kDefaultTimeout) const;

        // Closes stdin (EOF) and waits for the CLI to return; terminates the test process if it
        // does not within `timeout` (a hung CLI cannot be recovered). Returns the full output.
        std::string finish(std::chrono::milliseconds timeout = kDefaultTimeout);
        // True once the CLI's main function has returned (e.g. after `q`).
        bool exited() const { return exited_.load(); }

    private:
        BlockingInputBuf input_;
        SyncStringBuf output_;
        std::streambuf* previousIn_ = nullptr;
        std::streambuf* previousOut_ = nullptr;
        std::atomic<bool> exited_{false};
        std::thread thread_;
        bool finished_ = false;
        std::size_t consumed_ = 0;       // output already returned by run()
};

// Runs the CLI to completion with `input` as stdin (EOF after it) and returns its stdout.
// Terminates the test process if the CLI does not finish within `timeout`.
std::string runCli(const std::string& input, std::chrono::milliseconds timeout = kDefaultTimeout);

// The result of runCliWithArgs.
struct CliRun {
    int status = -1;     // main()'s return value
    std::string out;     // everything printed to std::cout
    std::string err;     // everything printed to std::cerr
};

// Runs the CLI to completion with `args` as its command-line arguments (after the program name)
// and `input` as stdin (EOF after it), capturing std::cout and std::cerr. Terminates the test
// process if the CLI does not finish within `timeout`.
CliRun runCliWithArgs(const std::vector<std::string>& args, const std::string& input = "",
                      std::chrono::milliseconds timeout = kDefaultTimeout);

}
