# CLOB test suite

Automated tests for the order book (`include/`, `src/`) and its CLI (`main.cpp`), built with
CMake/CTest and [doctest](https://github.com/doctest/doctest) (vendored in `third_party/doctest`, no
extra dependency). The default suite is offline and deterministic: the network is replaced at the
connector boundary by a scripted fake. Live Binance smoke tests are optional and run separately.

## Quick start

Install the [build prerequisites and Binance Spot connector](../README.md#prerequisites)
first. Run the commands below from the repository root with `VCPKG_ROOT` set.
The default build registers **185 offline tests**. Enabling live tests adds four more.
The `-LE live` filter below keeps the run offline in either configuration.

```sh
# Configure and build the application and the tests (the tests are on by default: CLOB_BUILD_TESTS=ON)
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build build

# Run every offline test (no network)
ctest --test-dir build -LE live -j8 --output-on-failure
```

The application alone still builds as before: `cmake --build build --target clob` (or configure
with `-DCLOB_BUILD_TESTS=OFF`).

Each doctest `TEST_CASE` is registered as its own CTest test and runs in its own process, so a
test that crashes, aborts or hangs cannot affect the others, and CTest's timeout bounds each one.

### Subsets

| Label         | Contents                                                              | Tests |
|---------------|-----------------------------------------------------------------------|------:|
| `unit`        | checkEvents, updateTree, applySnapshot, performUpdate, SymbolStream   |    70 |
| `integration` | happy path, symbol management, recovery, printing, destruction       |    45 |
| `concurrency` | control thread, workers and I/O threads interleaving                 |     9 |
| `stress`      | large volumes, many symbols, many cycles, deep books, repeated gaps  |     5 |
| `cli`         | `main.cpp` in process (25) + the real `clob` binary on golden input (11) |  36 |
| `e2e`         | whole CLI sessions over simulated exchange streams                   |     6 |
| `support`     | self-tests of the test infrastructure                                |    14 |
| `live`        | real Binance (only with `-DCLOB_LIVE_TESTS=ON`)                       |     4 |

```sh
ctest --test-dir build -L unit                          # one label
ctest --test-dir build -LE stress                       # everything but the stress tests
ctest --test-dir build -R '^Recovery - '                # by name
build/tests/clob_test_recovery                          # one executable, all its cases
build/tests/clob_test_recovery -tc='Recovery - gives up*' -s   # one case, show every assertion
ctest --test-dir build -L concurrency --repeat until-fail:20   # look for flakiness
```

### Options

| CMake option             | Default | Meaning                                                         |
|--------------------------|---------|-----------------------------------------------------------------|
| `CLOB_BUILD_TESTS`       | `ON`    | build `tests/`                                                  |
| `CLOB_LIVE_TESTS`        | `OFF`   | also register the live Binance tests with CTest                 |
| `CLOB_TEST_TIMEOUT`      | `60`    | CTest timeout per test case, seconds (scaled for sanitizers)    |
| `CLOB_SANITIZERS`        | empty   | value for `-fsanitize=` (root `CMakeLists.txt`)                 |

## Live Binance smoke tests

`build/tests/clob_test_live` is always built (linked with the real connector) but is not part of
the default run. It needs network access and uses only public market data (no API key).

```sh
cmake -S . -B build -DCLOB_LIVE_TESTS=ON && cmake --build build
ctest --test-dir build -L live --output-on-failure      # or run build/tests/clob_test_live
```

It adds BTCUSDT (and BTCUSDT + ETHUSDT together) and checks invariants only, never prices or
quantities: the book syncs, its update ID advances, prices and quantities are positive, bids are
sorted best first, asks best first, the best bid is below the best ask, the printout parses; an
unknown symbol is rejected with `UNKNOWN_SYMBOL`; and the depth limit reaches Binance (a BTCUSDT
snapshot has at most 100 levels per side by default and more than 100 with limit 5000 -- level
counts only).

## Sanitizers

Use a separate build directory per sanitizer. Timeouts inside the tests and CTest's limits are
scaled automatically (`CLOB_TEST_TIMEOUT_SCALE`: 4 for ASan/UBSan, 10 for TSan) and the stress
volumes are divided by the same factor.

```sh
# AddressSanitizer + UndefinedBehaviorSanitizer
cmake -S . -B build-asan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DCLOB_SANITIZERS=address,undefined \
      -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build build-asan
ASAN_OPTIONS=halt_on_error=1:detect_stack_use_after_return=1 \
UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1 ctest --test-dir build-asan -j8 --output-on-failure

# ThreadSanitizer
cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DCLOB_SANITIZERS=thread \
      -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build build-tsan
TSAN_OPTIONS=halt_on_error=1:second_deadlock_stack=1 ctest --test-dir build-tsan -j8 --output-on-failure
```

Notes: the vcpkg-built connector library is not instrumented, so races inside it are not seen
(the offline tests replace its network code anyway). LeakSanitizer is not available with Apple
clang on macOS; on Linux, ASan also reports leaks. If libc++ container-overflow reports appear
from uninstrumented code, add `detect_container_overflow=0` to `ASAN_OPTIONS`.

## Coverage

Clang source-based coverage (on Linux use `llvm-profdata`/`llvm-cov` instead of `xcrun …`):

```sh
cmake -S . -B build-cov -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DCMAKE_CXX_FLAGS="-fprofile-instr-generate -fcoverage-mapping" \
      -DCMAKE_EXE_LINKER_FLAGS="-fprofile-instr-generate" \
      -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build build-cov
LLVM_PROFILE_FILE=$PWD/build-cov/prof/%p.profraw ctest --test-dir build-cov -j8
xcrun llvm-profdata merge -sparse build-cov/prof/*.profraw -o build-cov/merged.profdata
xcrun llvm-cov report build-cov/clob $(for b in build-cov/tests/clob_test_*; do [ -x "$b" ] && echo -object "$b"; done) \
      -instr-profile build-cov/merged.profdata src include main.cpp
```

Results are in [Results](#results) below.

## Strategy

### What is real and what is faked

Everything in the order book runs for real: `Book`, `SymbolStruct`, `SymbolStream`, the worker
threads, `checkEvents`, `updateTree`, `performUpdate`, `applySnapshot`, recovery, printing and
`main.cpp`'s command loop. Only the network is replaced, at the narrowest point possible:

* `include/Connector.h` declares the exact binance-connector-cpp calls `SymbolStream` makes
  (connect, subscribe to `<symbol>@depth`, register the message callback, wait for the
  subscription, unsubscribe, disconnect, REST depth snapshot). `src/Connector.cpp` forwards each
  call 1:1 to the connector; the application uses it.
* The offline test executables link `support/FakeDefaultConnector.cpp` instead (a link seam), and
  most tests also inject a `FakeConnector` explicitly (`Book book(fake);`).
* `support/FakeConnector` is scripted and thread-safe. It mirrors the connector's contract:
  callbacks run on the calling ("I/O") thread, payloads that arrive before the callback is
  registered are buffered, `unsubscribe()` waits for a running callback and no callback starts
  after it, errors are the connector's own exception types (`BadRequestError` with code -1121,
  `WebsocketTimeoutError`, ...). JSON payloads are decoded with the connector's own model code.
  A dropped connection is not a fake operation: the real connector reconnects and resubscribes
  by itself, so a test models it as missing events followed by an update-ID gap.

### Independent expected values

Expected books are literals in the test or come from `support/ReferenceBook`: a separate model
that stores prices and quantities as fixed-point integers and shares no code with `Book`,
`updateTree` or the connector's `Decimal`. `ExchangeSimulator` produces deterministic, contiguous
depth streams and matching snapshots from a seed (raw `std::mt19937_64` output, identical on every
platform). `checkEvents` tests use explicit update IDs and spell out the expected remaining batch,
keeping sequence validation (gaps, stale events) separate from payload validation (fields, rows).

### Public behavior first

Tests drive the public API (`addSymbol`, `removeSymbol`, `printSymbolTree`, `printSymbols`, the
CLI) whenever it can show the behavior. Two seams give access where it cannot:
`BookTestAccess` (a `friend` of `Book`, `support/BookTestAccess.h`) reads a symbol's state under
its mutex and calls a private step directly, and `include/BookInternal.h` exposes `checkEvents`
and `updateTree`. Malformed payloads always travel through the real pipeline
(I/O thread → queue → worker → `checkEvents` → `performUpdate`) instead of calling a function with
arguments that violate its preconditions.

### Threading and timing

The tests keep the design's threading model: one control thread calls `Book` (the CLI thread; in
the tests the main thread), each symbol has a worker thread, and the connector's I/O thread
delivers events (in the tests, whichever thread calls `FakeConnector::emit`). Book's public
methods are never called from two threads at once. One test adds a probe thread that calls no
`Book` method: it samples a symbol's book under the book mutex with `try_lock`, because the
mutex is not fair and a blocked reader such as the control thread seldom gets in between two
steps of the worker (see the torn-print test in `concurrency/`).

Interleavings are forced with latches, atomics and the fake's snapshot gates. Every wait is
bounded: `waitUntil` polls a condition up to a deadline, `staysFalseFor` checks that something does
*not* happen within a window, `runWithDeadline` and `CliSession::finish` end the process with a
"HANG" message if an operation does not return. No test sleeps for a "long enough" time. To
prove that something did not happen (e.g. an event was dropped, not merely delayed), a test sends
a later sentinel event and checks the state once the sentinel has been applied.

### Output

`CoutCapture` redirects `std::cout` into a mutex-protected buffer (workers print from their own
threads). doctest's own reports go to a separate stream on the original stdout, so a failure is
never swallowed by a capture. Printed books are parsed back (`parsePrintedBooks`) and compared
level by level; the exact format is asserted separately. Watchlist order is never assumed.

### CLI

`main.cpp` is not modified for testing. `cli/cli_main.cpp` compiles it into the tests with `main`
renamed to an `int` function, so `main` must return a value on every path (only the real `main`
may end without one; the test build makes a missing `return` an error). `cli/CliRunner` runs it
on its own thread with a blocking stdin buffer and captured stdout, so a test can type commands,
act as the network meanwhile, and read the answers; `runCliWithArgs` also passes command-line
arguments and returns the exit status and stderr. Input stays whitespace-separated, as designed:
a command and its symbol may be on different lines. The golden sessions in `cli/sessions/*.in`
run the real `clob` binary with only offline-safe commands (no `a`), optionally with arguments
(`*.args`), and compare its stdout byte for byte with `*.out` (and its exit status and stderr
where `*.status` / `*.err` exist).

The command line is `clob [-l <limit>] [-L <level>]`: `<limit>`, the price levels per side requested in each
order book snapshot, is 100 (the default) or 5000. The in-process tests check that each accepted
form reaches the connector before the first snapshot request and that anything else is rejected
(the problem and the usage on stdout, exit status 1, nothing started); the golden sessions check
one accepted and one rejected value on the real binary; a live test checks that the limit
reaches Binance.

## Layout

```
tests/
  CMakeLists.txt            targets, labels, timeouts, golden sessions, live registration
  README.md                 this file
  production-changes.diff   the testability changes to the application's own files (see below)
  support/                  FakeConnector, FakeDefaultConnector (link seam), ReferenceBook and
                            ExchangeSimulator, TestHelpers (builders, waits, capture, parsing),
                            BookTestAccess, doctest main, test_support_selftest.cpp
  unit/                     test_check_events, test_update_tree, test_apply_snapshot,
                            test_perform_update, test_symbol_stream
  integration/              test_happy_path, test_symbol_management, test_recovery, test_print,
                            test_destruction
  concurrency/              test_concurrency
  stress/                   test_stress
  cli/                      cli_main.cpp (renamed main), CliRunner, test_cli,
                            test_cli_runner_selftest, run_cli_session.cmake,
                            sessions/*.in|.out (+ optional .args|.status|.err)
  e2e/                      test_e2e (offline end to end through the CLI)
  live/                     test_live_binance (optional, real network)
  third_party/doctest/      doctest 2.5.3 (single header) and its CTest integration
```

Every test case starts with a comment that says **What** it checks and **How**.

## Changes to the application (testability only)

The diff of the testability changes is in `tests/production-changes.diff` (8 files, about 200
added lines, of which 116 are the two new connector files), relative to the code before testing
began. No behavior was changed and no bug was fixed:

| File | Change | Why |
|------|--------|-----|
| `include/Connector.h` (new) | `MarketDataConnector` / `DepthStreamConnection` interfaces and `defaultConnector()` | the network seam |
| `src/Connector.cpp` (new) | Binance implementation: the connector calls `SymbolStream` used to make inline, moved 1:1 | application keeps using the real network |
| `include/Stream.h` | holds `MarketDataConnector&` and a `unique_ptr<DepthStreamConnection>` instead of the connector's client/connection/stream; constructor takes a connector (default `defaultConnector()`); `#pragma once` | dependency injection |
| `src/Stream.cpp` | `getSnapshot` calls `connector_.getDepthSnapshot(symbol_)` (timing/logging kept) | dependency injection |
| `include/Book.h` | `Book()` and `explicit Book(MarketDataConnector&)`; `SymbolStruct` takes the connector; `friend struct BookTestAccess;`; `#pragma once` | injection and white-box access |
| `src/Book.cpp` | anonymous namespace renamed `book_internal` (+ explicit `updateTree` instantiations); the two constructors; `try_emplace` passes the connector | unit-test `checkEvents`/`updateTree` |
| `include/BookInternal.h` (new) | declarations of `checkEvents` and `updateTree` | as above |
| `CMakeLists.txt` | `clob_core` library + `clob_binance_connector`; `clob` links both; `CLOB_SANITIZERS`; `CLOB_BUILD_TESTS` + `add_subdirectory(tests)` | share the code with the tests |

One detail differs only when a `SymbolStream` constructor throws (e.g. the subscription times
out): the connector objects now live in one member declared after the queue mutex and condition
variable, so they are destroyed before them. Before, the client and connection were destroyed
after them. In normal destruction `stop()` has already unsubscribed and disconnected, so nothing
can observe the order; in the constructor-failure path the new order is the safer one.

### Later feature change: the snapshot depth limit (`-l`)

Made on request after the testability changes, so not part of `production-changes.diff`:

| File | Change |
|------|--------|
| `main.cpp` | `init(argc, argv)` reads `[-l <limit>]` (100 or 5000; default 100) and calls `defaultConnector().setDepthLimit(...)`; on invalid arguments it prints the problem and the usage to stdout and `main` returns 1 before creating the `Book`; `main` returns 0 explicitly |
| `include/Connector.h` | `MarketDataConnector::setDepthLimit(int)`; `getDepthSnapshot` requests that many levels per side |
| `src/Connector.cpp` | the Binance connector keeps the limit in a private member (initially 100, Binance's default) and passes it as `DepthParams::limit` |

The limit is configuration set once at startup, before any symbol is added; it is not
synchronized with snapshot requests in progress.

### Logger-level option (`-L`)

`main.cpp` also accepts `-L <level>` with `d` (Debug, default), `i` (Info), `w` (Warn),
`e` (Error), or `n` (None), in either case. The log level and snapshot depth are both applied
only after all arguments have been validated. In-process CLI tests verify the connector's
actual `Logger::level()`, both option orders, repeated options and invalid arguments.

## What the fake assumes about Binance and the connector

* Snapshot: `lastUpdateId`, `bids`, `asks`, rows of exactly `[price, quantity]` strings.
* Diff event: `e`, `E`, `s`, `U`, `u`, `b`, `a`; consecutive events satisfy `U = previous u + 1`
  unless events were lost (reconnect), in which case the stream resumes after a gap; around a
  reconnect, events may repeat.
* The connector: callbacks on its I/O thread, buffering (up to 1000 payloads) before
  `on_message`, `unsubscribe()` waits for a running callback, automatic reconnect and resubscribe,
  REST errors as `BadRequestError` (-1121 = unknown symbol, -1100 = illegal characters) and other
  `binance::common` exceptions, WebSocket errors as `WebsocketError` subclasses.

## Results

### Verification on 14 December 2026

The following runs used commit `dcb5ac1` on macOS arm64 with Apple Clang 21
and binance-connector-cpp 4.0.0.

| Check | Result |
|---|---|
| Release build, offline suite | 185/185 passed |
| Debug build, AddressSanitizer and UndefinedBehaviorSanitizer | 185/185 passed with no sanitizer reports |
| Debug build, ThreadSanitizer | 185/185 passed with no sanitizer reports |
| Repeated integration, concurrency, stress and end-to-end tests | All 65 cases passed 20 consecutive runs each |
| Live Binance smoke tests | All four attempts failed during DNS resolution, before reaching Binance |

To repeat the 65-case check, use a Release build and run

```sh
ctest --test-dir build -j 6 -L 'integration|concurrency|stress|e2e' --repeat until-fail:20 --output-on-failure
```

A separate Release run with the corrected `Unknown symbol` message and matching
CLI expectations also passed all 185 offline tests. Sanitizer and coverage results
refer to `dcb5ac1`.

The 13 December report recorded 178 offline passes and three live passes for an
earlier suite. The current suite includes four live tests. Live latency measurements
come from a separate market-data capture.

### Offline coverage

The [coverage build](#coverage) passed all 185 tests. The table covers the application
sources and headers. LLVM reported profile mismatches for test helpers and doctest.
The offline suite uses the fake connector, so coverage of the production network adapter is limited.

| Source | Lines covered | Branches covered |
|---|---:|---:|
| `src/Book.cpp` | 297/299 (99.33%) | 92/96 (95.83%) |
| `src/Stream.cpp` | 48/48 (100%) | 8/8 (100%) |
| `src/Connector.cpp` | 5/28 (17.86%) | — |
| `main.cpp` | 132/132 (100%) | 74/76 (97.37%) |
| Headers in `include/` | 39/39 (100%) | — |
| **Total** | **521/546 (95.42%)** | **174/180 (96.67%)** |

### Earlier mutation testing

In the earlier mutation run, 45 bugs were injected one at a time into a copy of
the production code and the suite was run against each: off-by-one gap and stale checks in
`checkEvents`, missing field/symbol/ID checks, `updateTree` validation and deletion, the book lock
in `performUpdate`, snapshot application and validation, the recovery limit and its reset, the
worker's failure handling (flag, message, stream stop), add/remove status mapping and cleanup,
printing, the event queue (lost wake-ups, ordering, clearing, stop handling), the stream's
shutdown order, and CLI parsing (`q`, `p`, line-based input). **The suite detected all 45.** The last one
found -- dropping `terminated = true` from `performUpdate`'s error path, which would let a
concurrent print show a half-applied book -- is covered by
`performUpdate - a failing row marks the symbol terminated before the error leaves it`.

Two more were run after the review below: removing both stale-event guards at once (the one in
`checkEvents` and the one in `performUpdate`) now also fails the three integration/E2E tests
that claim old events are dropped, and releasing the book mutex between an event's bid and ask
updates fails the torn-print test in 20 of 20 runs (6 of 20 before the probe thread was added).

### Review of the tests themselves

An earlier review led to these changes in the test suite.

* Three tests that claim old or repeated events are dropped could not fail: replaying events up
  to the book's own ID, in order, rebuilds the same book. They now use old events that touch
  levels nothing later overwrites (verified with the mutant above).
* The torn-print test was probabilistic with a low hit rate; the probe thread raised it (above).
* A check that was always true (an earlier entry of the same name was in the fake's log) now
  counts the entries; ordering checks on the log first check that both entries exist.
* Failure paths that would abort or stall instead of failing cleanly: a failing `REQUIRE` with a
  joinable `std::thread`, an unbounded latch wait, a consumer that would wait forever if an emit
  were refused, and assertions taken while a snapshot gate was closed (a failure would have waited
  for the gate's 30 s safety timeout; `OpenGateOnExit` now reopens it).
* Paths that were not covered and now are: an interactive session where the symbol comes on a
  later line, re-adding a terminated symbol when the connection, subscription or confirmation
  fails, a failed add whose cleanup `disconnect()` also throws, and an exception that is not a
  connector error while connecting.

### Known CLI behavior

The CLI tests compare output exactly, including spelling and whitespace.
When changing a message, update the corresponding expectations in
`tests/cli/test_cli.cpp` and any affected golden sessions.

1. A successful removal prints an extra blank line.
2. A terminated symbol prints `symbol terminated` without its name, and `l` lists it without a status marker.
3. A worker writes its failure message to `std::cout` in several operations. Its output can interleave with CLI output.

### Design gaps and observations

1. **Stalled feed**: if the stream stops delivering without the connector reconnecting, the book
   keeps serving its last state indefinitely; nothing detects or reports staleness
   (`Symbol management - stalled feed keeps serving the last book (design gap)`).
2. **Recovery failure policy**: a failed resync REST request (network error, rate limit, -1121)
   terminates the worker when the connector throws. The connector may retry internally. Three consecutive snapshots
   that do not close the gap also stop the worker. The user must add the symbol back by hand. There
   is no delay between resync attempts.
3. `updateTree` is not atomic: rows of an event before a rejected row stay applied. The
   half-applied book is hidden because the symbol is marked terminated under the same lock and
   prints `symbol terminated` until it is added back (which rebuilds it).
4. Snapshot validation accepts a zero `lastUpdateId`, skips zero-quantity rows, keeps the last of
   duplicate prices, accepts a crossed book, and applies a resync snapshot older than the current
   book.
5. Overlapping event ranges (`U <= last < u`) are accepted after the first event; harmless because
   levels carry absolute quantities, and the next event normally starts at `last + 1`.
6. The connector's `Decimal` parsing is lenient (`+5`, `1e2`, `.5`, `0010.5`, `-0`); `-0` counts as
   zero (removes the level) rather than as an invalid negative quantity.
7. Symbols are passed verbatim (no upper-casing): `btcusdt` fails with the generic "add failed"
   (Binance -1100), not "unknown symbol". A REST timeout during `a` is also reported as "add
   failed", not as a timeout (only WebSocket timeouts map to `CONNECTION_TIMEOUT`).
8. The REST snapshot requests 100 levels per side by default (5000 with `-l 5000`), so levels
   deeper than the limit are never fully known.
9. `removeSymbol` (and quitting) waits for an in-flight REST snapshot; there is no cancellation.
10. A terminated symbol's stream is stopped twice (by the worker, then on removal); harmless
    because unsubscribe/disconnect are idempotent.
11. The pending-event queue is unbounded: a worker that cannot keep up grows it without limit.
12. The initial snapshot is printable before the worker has checked all buffered events.
    An immediate print may show the snapshot ID even when the first queued event will trigger recovery.

### Not tested

* The real connector's reconnect/resubscribe behavior and real WebSocket/REST timing (the fake
  models a reconnect as a pause plus a gap; the 5 s subscription timeout is recorded, not waited).
* `src/Connector.cpp` is exercised only by the live tests.
* Log output content (logging runs in every test but is not asserted), and the `catch (...)` in
  `book_internal::logMessage` for a formatter that throws.
* Memory growth of the unbounded event queue, and latency/performance targets (stress tests
  report timings but assert none).
* That a printed book is never torn is checked by sampling (the control thread's prints and a
  probe thread), which could miss a rare interleaving: no test can stop the worker inside its
  critical section without changing the production code.
* More than 1000 payloads before `on_message` (the connector's buffer limit): the application registers
  the callback immediately after subscribing. The tests do not exercise a delay at this point.
