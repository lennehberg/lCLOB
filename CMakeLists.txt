cmake_minimum_required(VERSION 3.24)
project(CLOB LANGUAGES CXX)

# for ZED
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Optional sanitizer build (use a separate build directory), e.g.
#   -DCLOB_SANITIZERS=address,undefined   or   -DCLOB_SANITIZERS=thread
set(CLOB_SANITIZERS "" CACHE STRING "Value for -fsanitize= (empty: no sanitizers)")
if(CLOB_SANITIZERS)
    add_compile_options(-fsanitize=${CLOB_SANITIZERS} -fno-omit-frame-pointer -g)
    add_link_options(-fsanitize=${CLOB_SANITIZERS})
    if(CLOB_SANITIZERS MATCHES "undefined")
        add_compile_options(-fno-sanitize-recover=undefined)
    endif()
endif()

find_package(binance-connector-cpp CONFIG REQUIRED COMPONENTS spot)

# Order book logic, shared by the application and the tests.
add_library(clob_core STATIC src/Book.cpp src/Stream.cpp)
target_include_directories(clob_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_features(clob_core PUBLIC cxx_std_20)
target_link_libraries(clob_core PUBLIC binance::spot)

# The Binance network connector: defines defaultConnector() (see include/Connector.h).
# The offline tests link a fake one instead.
add_library(clob_binance_connector OBJECT src/Connector.cpp)
target_link_libraries(clob_binance_connector PUBLIC clob_core)

add_executable(clob main.cpp)
target_link_libraries(clob PRIVATE clob_binance_connector)   # brings clob_core

option(CLOB_BUILD_TESTS "Build the test suite (tests/)" ON)
if(CLOB_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
