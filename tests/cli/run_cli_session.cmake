# Runs the real `clob` executable with INPUT on stdin and compares its stdout with EXPECTED.
# Optional files next to INPUT (<name>.in):
#   <name>.args    command-line arguments, one per line
#   <name>.status  the expected exit status (default 0)
#   <name>.err     the expected stderr, compared only when this file exists (in a normal run the
#                  connector's logger also writes to stderr)
# Usage: cmake -DCLOB_EXE=<clob> -DINPUT=<session.in> -DEXPECTED=<session.out> -P run_cli_session.cmake
foreach(var CLOB_EXE INPUT EXPECTED)
    if(NOT DEFINED ${var})
        message(FATAL_ERROR "run_cli_session.cmake: ${var} is not set")
    endif()
endforeach()

get_filename_component(dir ${INPUT} DIRECTORY)
get_filename_component(name ${INPUT} NAME_WE)
set(base ${dir}/${name})
set(args "")
if(EXISTS ${base}.args)
    file(STRINGS ${base}.args args)
endif()
set(expected_status 0)
if(EXISTS ${base}.status)
    file(STRINGS ${base}.status expected_status LIMIT_COUNT 1)
    string(STRIP "${expected_status}" expected_status)
endif()

execute_process(
    COMMAND ${CLOB_EXE} ${args}
    INPUT_FILE ${INPUT}
    OUTPUT_VARIABLE actual
    ERROR_VARIABLE errors
    RESULT_VARIABLE status
    TIMEOUT 20)

file(READ ${EXPECTED} expected)

if(NOT status STREQUAL expected_status)
    message(FATAL_ERROR "clob ${args} exited with '${status}' (expected ${expected_status})\n--- stdout ---\n${actual}\n--- stderr ---\n${errors}")
endif()
if(NOT actual STREQUAL expected)
    message(FATAL_ERROR "stdout differs from ${EXPECTED}\n--- expected ---\n${expected}\n--- actual ---\n${actual}\n--- stderr ---\n${errors}")
endif()
if(EXISTS ${base}.err)
    file(READ ${base}.err expected_errors)
    if(NOT errors STREQUAL expected_errors)
        message(FATAL_ERROR "stderr differs from ${base}.err\n--- expected ---\n${expected_errors}\n--- actual ---\n${errors}")
    endif()
endif()
message(STATUS "OK: ${INPUT}")
