#include "include/Book.h"
#include "include/Connector.h"
#include <iostream>
#include <binance/common/logger.hpp>
#include <chrono>
#include <format>
#include <string_view>

 namespace {
     int addSymbol(Book& bk) {
        std::string symbol;
        if (!(std::cin >> symbol)) return 1;
        int ret = bk.addSymbol(symbol);
        switch (ret){
            case OK:
                std::cout << "Symbol " << symbol << " added!" << std::endl;
                break;
            case ADD_FAILED:
                std::cout << "Symbol " << symbol << " add failed!" << std::endl;
                break;
            case UNKNOWN_SYMBOL:
                std::cout << "Unknown symbol: " << symbol << std::endl;
                break;
            case DUPLICATE:
                std::cout << "Symbol " << symbol << " already added!" << std::endl;
                break;
            case CONNECTION_FAILED:
                std::cout << "Symbol " << symbol << " connection failed! Please try again..." << std::endl;
                break;
            case CONNECTION_TIMEOUT:
                std::cout << "Symbol " << symbol << " connection timed-out! Please try again..." << std::endl;
                break;
        }
        return 0;
    }

    int removeSymbol(Book& bk) {
        std::string symbol;
        if (!(std::cin >> symbol)) return 1;
        int ret = bk.removeSymbol(symbol);
        switch (ret){
            case OK:
                std::cout << "Symbol " << symbol << " removed!\n" << std::endl;
                break;
            case NOT_FOUND:
                std::cout << "Symbol " << symbol << " not in watchlist" << std::endl;
        }
        return 0;
    }

    void printSymbol(Book& bk) {
        std::string symbol;
        if (!(std::cin >> symbol)) return;
        bk.printSymbolTree(symbol);
    }
}

// Reads the command line: clob [-l <limit>] [-L <level>]. Both options are optional;
// the snapshot depth defaults to 100 and the logger level defaults to Debug.
// Invalid arguments print the problem and usage to stderr without applying either setting.
bool init(int argc, char* argv[]) {
    using common::LogLevel;
    constexpr std::string_view usage =
        "Usage: clob [-l <limit>] [-L <level>]\n"
        "  -l <limit>  price levels per side in each order book snapshot: 100 (default) or 5000\n"
        "  -L <level>  log level: d=Debug (default), i=Info, w=Warn, e=Error, n=None (case-insensitive)\n";
    int depthLimit = 100;
    LogLevel logLevel = LogLevel::Debug;
    for (int i = 1; i < argc; ++i) {
        const std::string_view argument = argv[i];
        if (argument == "-l") {
            if (i + 1 == argc) {
                std::cout << "Missing limit after -l\n" << usage;
                return false;
            }
            const std::string_view limit = argv[++i];
            if (limit == "100") {
                depthLimit = 100;
            }
            else if (limit == "5000") {
                depthLimit = 5000;
            }
            else {
                std::cout << "Invalid limit: " << limit << " (must be 100 or 5000)\n" << usage;
                return false;
            }
        }
        else if (argument == "-L") {
            if (i + 1 == argc) {
                std::cout << "Missing level after -L\n" << usage;
                return false;
            }
            const std::string_view level = argv[++i];
            if (level == "d" || level == "D") logLevel = LogLevel::Debug;
            else if (level == "i" || level == "I") logLevel = LogLevel::Info;
            else if (level == "w" || level == "W") logLevel = LogLevel::Warn;
            else if (level == "e" || level == "E") logLevel = LogLevel::Error;
            else if (level == "n" || level == "N") logLevel = LogLevel::None;
            else {
                std::cout << "Invalid log level: " << level << " (must be d, i, w, e or n)\n" << usage;
                return false;
            }
        }
        else {
            std::cout << "Unknown argument: " << argument << "\n" << usage;
            return false;
        }
    }
    common::Logger::set_level(logLevel);
    defaultConnector().setDepthLimit(depthLimit);
    return true;
}

void run(Book& bk) {
    std::string input;
    std::cout << "Welcome!\n";
    std::cout << "Commands: q - quit, l - list watched symbols, a - add symbol, r - remove symbol, p - print symbol tree, h - help" << std::endl;
    while(std::cin >> input) {
        if (input == "q") {
            std::cout << "quitting..." <<std::endl;
            break;
        }
        if (input == "h") {
            std::cout << "Commands: q - quit, l - list watched symbols, a - add symbol, r - remove symbol, p - print symbol tree, h - help" << std::endl;
            continue;
        }
        else if (input == "l") {
            bk.printSymbols();
        }
        else if (input == "a") {
            addSymbol(bk);
        }
        else if (input == "r") {
            removeSymbol(bk);
        }
        else if (input == "p") {
            printSymbol(bk);
        }
        else {
            std::cout << "Invalid command " << input << std::endl;
        }
    }
}

int main(int argc, char* argv[]) {
    // parse arguements and init the book
    if (!init(argc, argv)) return 1;
    Book bk = {};
    // run the book-keeping
    run(bk);
    return 0;
}
