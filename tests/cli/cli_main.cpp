// Compiles main.cpp into the in-process CLI tests, with main() renamed.
//
// The macro turns
//     int main(int argc, char* argv[]) {
// into
//     int clob_cli_main_unused(int, char**); int clob_cli_main(int argc, char* argv[]) {
// so a test can pass arguments and read the exit status. Only the real main() may end without a
// return statement (the renamed copy would flow off its end: undefined behavior), so main.cpp's
// main() must return a value on every path; the test build makes a missing return an error
// (-Werror=return-type, tests/CMakeLists.txt).
// The headers main.cpp includes are included first, so the macro only rewrites main.cpp itself.
#include "Book.h"
#include "Connector.h"
#include <binance/common/logger.hpp>
#include <chrono>
#include <format>
#include <iostream>
#include <string_view>

#define main clob_cli_main_unused(int, char**); int clob_cli_main
#include "../../main.cpp"
#undef main
