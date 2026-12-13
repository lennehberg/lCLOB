# CLOB test suite -- see tests/README.md.
#
# Every doctest TEST_CASE is registered as its own CTest test (doctest_discover_tests), so each
# case runs in a fresh process: a case that crashes, aborts or hangs cannot take others with it,
# and CTest's TIMEOUT bounds every case.

include(${CMAKE_CURRENT_SOURCE_DIR}/third_party/doctest/doctest.cmake)

set(CLOB_TEST_TIMEOUT 60 CACHE STRING "CTest timeout of one test case, in seconds")
option(CLOB_LIVE_TESTS "Also register the live Binance smoke tests with CTest (needs network)" OFF)

# Timeouts inside the tests are multiplied by this: sanitizers slow everything down.
if(CLOB_SANITIZERS MATCHES "thread")
    set(CLOB_TEST_TIMEOUT_SCALE 10)
elseif(CLOB_SANITIZERS)
    set(CLOB_TEST_TIMEOUT_SCALE 4)
else()
    set(CLOB_TEST_TIMEOUT_SCALE 1)
endif()

add_library(clob_doctest INTERFACE)
target_include_directories(clob_doctest SYSTEM INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/third_party/doctest)

# Helpers shared by all test executables: fake connector, builders, reference model, main().
add_library(clob_test_support OBJECT
    support/doctest_main.cpp
    support/FakeConnector.cpp
    support/ReferenceBook.cpp
    support/TestHelpers.cpp)
target_include_directories(clob_test_support PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/support)
target_link_libraries(clob_test_support PUBLIC clob_core clob_doctest)

# defaultConnector() of the offline test executables: a process-wide FakeConnector (link seam).
add_library(clob_fake_default_connector OBJECT support/FakeDefaultConnector.cpp)
target_link_libraries(clob_fake_default_connector PUBLIC clob_test_support)

# CTest's limit for one test case, scaled like the timeouts inside the tests.
math(EXPR CLOB_CTEST_TIMEOUT "${CLOB_TEST_TIMEOUT} * ${CLOB_TEST_TIMEOUT_SCALE}")

# clob_add_test(<target> <label> <source>...): an offline doctest executable.
function(clob_add_test target label)
    add_executable(${target} ${ARGN})
    # Object libraries' objects are only linked into targets that link them directly.
    target_link_libraries(${target} PRIVATE clob_test_support clob_fake_default_connector)
    doctest_discover_tests(${target}
        PROPERTIES
            LABELS ${label}
            TIMEOUT ${CLOB_CTEST_TIMEOUT}
            ENVIRONMENT CLOB_TEST_TIMEOUT_SCALE=${CLOB_TEST_TIMEOUT_SCALE})
endfunction()

clob_add_test(clob_test_support_selftest  support     support/test_support_selftest.cpp)

clob_add_test(clob_test_check_events      unit        unit/test_check_events.cpp)
clob_add_test(clob_test_update_tree       unit        unit/test_update_tree.cpp)
clob_add_test(clob_test_apply_snapshot    unit        unit/test_apply_snapshot.cpp)
clob_add_test(clob_test_perform_update    unit        unit/test_perform_update.cpp)
clob_add_test(clob_test_symbol_stream     unit        unit/test_symbol_stream.cpp)

clob_add_test(clob_test_happy_path        integration integration/test_happy_path.cpp)
clob_add_test(clob_test_symbol_management integration integration/test_symbol_management.cpp)
clob_add_test(clob_test_recovery          integration integration/test_recovery.cpp)
clob_add_test(clob_test_print             integration integration/test_print.cpp)
clob_add_test(clob_test_destruction       integration integration/test_destruction.cpp)

clob_add_test(clob_test_concurrency       concurrency concurrency/test_concurrency.cpp)
clob_add_test(clob_test_stress            stress      stress/test_stress.cpp)

# CLI, in process: main.cpp compiled with main() renamed (cli/cli_main.cpp), plus a runner that
# drives it with scripted stdin and arguments while the fake connector plays the network. The
# renamed main() must return on every path (see cli/cli_main.cpp): a missing return is an error.
add_library(clob_cli_main OBJECT cli/cli_main.cpp cli/CliRunner.cpp)
target_include_directories(clob_cli_main PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/cli)
target_link_libraries(clob_cli_main PUBLIC clob_test_support)
if(NOT MSVC)
    target_compile_options(clob_cli_main PRIVATE -Werror=return-type)
endif()
clob_add_test(clob_test_cli               cli         cli/test_cli.cpp)
target_link_libraries(clob_test_cli PRIVATE clob_cli_main)
clob_add_test(clob_test_e2e               e2e         e2e/test_e2e.cpp)
target_link_libraries(clob_test_e2e PRIVATE clob_cli_main)
clob_add_test(clob_test_cli_runner_selftest support cli/test_cli_runner_selftest.cpp)
target_link_libraries(clob_test_cli_runner_selftest PRIVATE clob_cli_main)

# CLI, real executable: each tests/cli/sessions/<name>.in is piped into `clob`; its stdout must
# equal <name>.out byte for byte and it must exit with status 0. Optional <name>.args (arguments,
# one per line), <name>.status (expected exit status) and <name>.err (expected stderr) are read by
# cli/run_cli_session.cmake. Offline-safe commands only (no `a`): the real executable uses the
# real Binance connector.
file(GLOB CLOB_CLI_SESSIONS CONFIGURE_DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/cli/sessions/*.in)
foreach(session ${CLOB_CLI_SESSIONS})
    get_filename_component(name ${session} NAME_WE)
    add_test(NAME "CLI binary session - ${name}"
             COMMAND ${CMAKE_COMMAND}
                     -DCLOB_EXE=$<TARGET_FILE:clob>
                     -DINPUT=${session}
                     -DEXPECTED=${CMAKE_CURRENT_SOURCE_DIR}/cli/sessions/${name}.out
                     -P ${CMAKE_CURRENT_SOURCE_DIR}/cli/run_cli_session.cmake)
    set_tests_properties("CLI binary session - ${name}" PROPERTIES LABELS cli TIMEOUT 30)
endforeach()

# Live Binance smoke tests: always built, registered only with -DCLOB_LIVE_TESTS=ON.
# Linked with the real connector (src/Connector.cpp) instead of the fake default one.
add_executable(clob_test_live live/test_live_binance.cpp)
target_link_libraries(clob_test_live PRIVATE clob_test_support clob_binance_connector)
if(CLOB_LIVE_TESTS)
    doctest_discover_tests(clob_test_live PROPERTIES LABELS live TIMEOUT 180)
endif()
