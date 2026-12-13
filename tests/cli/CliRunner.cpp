#include "CliRunner.h"

#include <cstdio>
#include <cstdlib>
#include <iostream>

// main.cpp's main(), renamed by cli/cli_main.cpp.
int clob_cli_main(int argc, char* argv[]);

namespace clobtest {

// ---- BlockingInputBuf ---------------------------------------------------------------------------

void BlockingInputBuf::append(const std::string& text) {
    std::lock_guard lock(mutex_);
    pending_ += text;
    changed_.notify_all();
}

void BlockingInputBuf::close() {
    std::lock_guard lock(mutex_);
    closed_ = true;
    changed_.notify_all();
}

BlockingInputBuf::int_type BlockingInputBuf::underflow() {
    if (gptr() < egptr()) return traits_type::to_int_type(*gptr());
    std::unique_lock lock(mutex_);
    changed_.wait(lock, [&] { return !pending_.empty() || closed_; });
    if (pending_.empty()) return traits_type::eof();
    // The get area points into current_, which only this (reading) thread touches.
    current_.swap(pending_);
    pending_.clear();
    setg(current_.data(), current_.data(), current_.data() + current_.size());
    return traits_type::to_int_type(*gptr());
}

// ---- CliSession -------------------------------------------------------------------------------

namespace {
    int syncCount = 0;   // only the test thread uses it
}

CliSession::CliSession() {
    previousIn_ = std::cin.rdbuf(&input_);
    std::cin.clear();
    previousOut_ = std::cout.rdbuf(&output_);
    thread_ = std::thread([this] {
        char name[] = "clob";
        char* argv[] = {name, nullptr};
        clob_cli_main(1, argv);
        exited_ = true;
    });
    const bool welcomed = waitForOutput(kWelcome);
    CHECK_MESSAGE(welcomed, "the CLI did not print its welcome text; output:\n" << output_.str());
    if (welcomed) consumed_ = output_.str().find(kWelcome) + kWelcome.size();
}

CliSession::~CliSession() { finish(); }

void CliSession::send(const std::string& text) { input_.append(text); }

std::string CliSession::run(const std::string& commands, std::chrono::milliseconds timeout) {
    // An unknown command makes the CLI print "Invalid command <token>": a unique token after
    // `commands` marks the end of their output.
    const std::string token = "__clobtest_sync_" + std::to_string(++syncCount) + "__";
    const std::string marker = "Invalid command " + token + "\n";
    send(commands + "\n" + token + "\n");
    const bool answered = waitForOutput(marker, timeout);
    CHECK_MESSAGE(answered, "the CLI did not finish '" << commands << "' in time; output so far:\n"
                                                       << output_.str());
    const auto all = output_.str();
    const auto end = all.find(marker, consumed_);
    if (end == std::string::npos) return consumed_ < all.size() ? all.substr(consumed_) : std::string{};
    auto result = all.substr(consumed_, end - consumed_);
    consumed_ = end + marker.size();
    return result;
}

std::string CliSession::output() const { return output_.str(); }

bool CliSession::waitForOutput(const std::string& text, std::chrono::milliseconds timeout) const {
    return waitUntil([&] { return output_.str().find(text) != std::string::npos; }, timeout);
}

std::string CliSession::finish(std::chrono::milliseconds timeout) {
    if (!finished_) {
        input_.close();
        if (!waitUntil([&] { return exited_.load(); }, timeout)) {
            std::fprintf(stderr,
                         "\n[clobtest] HANG: the CLI did not return within %lld ms after its input "
                         "was closed; terminating the test process.\n--- CLI output so far ---\n%s\n",
                         static_cast<long long>(scaled(timeout).count()), output_.str().c_str());
            std::fflush(stderr);
            std::_Exit(3);
        }
        thread_.join();
        std::cout.rdbuf(previousOut_);
        std::cin.rdbuf(previousIn_);
        std::cin.clear();
        finished_ = true;
    }
    return output_.str();
}

std::string runCli(const std::string& input, std::chrono::milliseconds timeout) {
    CliSession session;
    session.send(input);
    return session.finish(timeout);
}

namespace {
    // Points a standard stream at `buffer` for its lifetime.
    class Redirect {
        public:
            Redirect(std::ios& stream, std::streambuf* buffer) :
            stream_(stream), previous_(stream.rdbuf(buffer)) {}
            ~Redirect() {
                stream_.rdbuf(previous_);
                stream_.clear();
            }
            Redirect(const Redirect&) = delete;
            Redirect& operator=(const Redirect&) = delete;

        private:
            std::ios& stream_;
            std::streambuf* previous_;
    };
}

CliRun runCliWithArgs(const std::vector<std::string>& args, const std::string& input,
                      std::chrono::milliseconds timeout) {
    std::vector<std::string> arguments{"clob"};
    arguments.insert(arguments.end(), args.begin(), args.end());
    std::vector<char*> argv;
    for (auto& argument : arguments) argv.push_back(argument.data());
    argv.push_back(nullptr);

    BlockingInputBuf in;
    in.append(input);
    in.close();
    SyncStringBuf out;
    SyncStringBuf err;
    CliRun result;
    {
        Redirect redirectIn(std::cin, &in);
        Redirect redirectOut(std::cout, &out);
        Redirect redirectErr(std::cerr, &err);
        runWithDeadline("the CLI with arguments", timeout, [&] {
            result.status = clob_cli_main(static_cast<int>(arguments.size()), argv.data());
        });
    }
    result.out = out.str();
    result.err = err.str();
    return result;
}

}
