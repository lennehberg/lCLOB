#pragma once
#include "FakeConnector.h"

namespace clobtest {

// The process-wide fake returned by defaultConnector() in the offline test executables.
// Book() and main.cpp's `Book bk = {};` use it. Call reset() on it at the start of a test that
// relies on it (each CTest test runs in a fresh process, but a direct run of the executable
// runs all test cases in one process).
FakeConnector& defaultFakeConnector();

}
