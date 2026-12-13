// doctest's main(), shared by every test executable.
//
// The tests redirect std::cout to check what Book and the CLI print (CoutCapture, CliSession).
// doctest reports through std::cout by default, so a failure reported while a capture is active
// would land in the capture instead of on the console. Reports therefore go to a separate stream
// on the original stdout buffer, unless --out or --quiet chose another destination. The stream is
// unit-buffered, so a report is not lost when CTest kills a test that hangs later.
#define DOCTEST_CONFIG_IMPLEMENT
#include "doctest.h"

#include <iostream>

int main(int argc, char** argv) {
    static std::ostream report(std::cout.rdbuf());
    report << std::unitbuf;
    doctest::Context context;
    context.applyCommandLine(argc, argv);
    context.setAsDefaultForAssertsOutOfTestCases();
    const auto* options = doctest::getContextOptions();
    if (options->out.size() == 0 && !options->quiet) context.setCout(&report);
    return context.run();
}
