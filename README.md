# CLOB — Binance Spot Order Book

A C++20 application that reconstructs and maintains local, in-memory Binance Spot order books. It supports tracking multiple symbols concurrently, reconciling REST depth snapshots with WebSocket updates, detecting gaps in update IDs and recovering automatically. The application is read-only: it tracks public market data and does not place or match orders.

## Prerequisites

- CMake 3.24 or later, Ninja and Git
- A C++20 compiler and standard library supporting `std::format`, `std::jthread` and `std::stop_token` (tested on macOS arm64 with Apple Clang 21)
- `curl`, `zip`, `unzip` and `tar` to bootstrap [vcpkg](https://github.com/microsoft/vcpkg)
- `make`, Perl with `IPC::Cmd` and `pkg-config` to build dependencies from source

On macOS with Xcode Command Line Tools and Homebrew, install the remaining tools with

```sh
brew install cmake ninja pkgconf
```

Homebrew's `pkgconf` provides the `pkg-config` executable. On Ubuntu 24.04, install the build tools with

```sh
sudo apt-get update
sudo apt-get install build-essential cmake ninja-build git curl zip unzip tar perl pkg-config
```

Run `pkg-config --version` to confirm it is on your `PATH` before installing the connector.

The application and optional live tests require access to Binance's public Spot API and WebSocket streams. No API key, secret or account is required. The offline tests do not require network access at runtime.

## Build

### 1. Install the dependency

If vcpkg is not already installed, clone and bootstrap it (macOS/Linux):

```sh
git clone https://github.com/microsoft/vcpkg.git "$HOME/vcpkg"
"$HOME/vcpkg/bootstrap-vcpkg.sh"
```

Set the path to your vcpkg installation and install the Spot feature from the [v4.0.0 connector release](https://github.com/binance/binance-connector-cpp/tree/v4.0.0). Run these commands from the CLOB repository root so vcpkg uses the connector's overlay port in classic mode.

```sh
export VCPKG_ROOT="$HOME/vcpkg"
git clone --branch v4.0.0 --depth 1 \
    https://github.com/binance/binance-connector-cpp.git "$HOME/binance-connector-cpp"
"$VCPKG_ROOT/vcpkg" install "binance-connector-cpp[spot]" \
    --overlay-ports="$HOME/binance-connector-cpp/ports"
```

If you already have those repositories locally, use their actual paths instead of cloning them again. Use the same vcpkg triplet for the dependency and the CLOB build.

### 2. Configure and compile

From the CLOB repository root, in the same shell where you set `VCPKG_ROOT`, run

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build build --parallel
```

The application and test suite are built by default. To build only the application, use `cmake --build build --target clob`, or configure with `-DCLOB_BUILD_TESTS=OFF` to omit the tests entirely.

## Usage

Start with the default REST snapshot depth (100 price levels per side):

```sh
./build/clob
```

For a larger initial snapshot, select 5,000 price levels per side:

```sh
./build/clob -l 5000
```

The `-l` option accepts `100` or `5000` and applies to both initial and recovery snapshots. This is the number of levels requested from Binance, not a hard cap on the size of the local order book. Subsequent updates can introduce additional price levels.

### Log level

Use `-L <level>` to select the logger's minimum severity. The level is a single letter (uppercase or lowercase); the flag itself is uppercase `-L`, unlike the lowercase snapshot-depth option `-l`.

| Value | Level | Messages emitted |
|---|---|---|
| `d` | Debug (default) | Debug, Info, Warn and Error |
| `i` | Info | Info, Warn and Error |
| `w` | Warn | Warn and Error |
| `e` | Error | Error only |
| `n` | None | No logger messages (ordinary CLI output remains available) |

For example, run with a 5,000-level snapshot and less verbose logging:

```sh
./build/clob -l 5000 -L i
```

Both options are optional, can appear in either order, and the last occurrence wins if an option is repeated. Invalid values or missing arguments print the command-line usage and exit before starting the application.

### Interactive commands

Use Binance symbol names in uppercase, e.g. `BTCUSDT` or `ETHUSDT`.

| Command | Description |
|---|---|
| `a <symbol>` | Add a symbol to the watchlist and initialize its order book. |
| `r <symbol>` | Remove a tracked symbol and stop its worker and stream. |
| `p <symbol>` | Print the symbol's order book and last applied update ID. |
| `l` | List tracked symbols. |
| `h` | Show the command list. |
| `q` | Quit and clean up all workers and connections. |

Example session (type these commands into the running application):

```text
a BTCUSDT
a ETHUSDT
l
p BTCUSDT
p ETHUSDT
r ETHUSDT
q
```

The output shows bids in descending price order and asks in ascending price order, with each price level's current quantity. Repeating `p` while a symbol is streaming shows its updated state. If a gap is being recovered, the command reports that the symbol is recovering instead of printing the stale data; try again shortly. If recovery fails and the worker terminates, re-add the symbol with `a <symbol>` to initialize a new book.

## Implementation overview

- **`Book` / `SymbolStruct`:** Own the watchlist, per-symbol bid and ask `std::map` containers, last applied update ID, mutex, status and worker. Prices and quantities use the connector's decimal type. Each price-level insert, replacement or removal is O(log N), where N is the number of levels on that side.
- **`SymbolStream`:** Owns a symbol's WebSocket connection and pending event queue. The connector callback appends events under a short lock and notifies the worker. The worker swaps its empty local deque with the pending deque in constant time and processes events outside the queue lock.
- **`MarketDataConnector`:** Isolates network calls from the core logic. The application uses the Binance implementation; offline tests substitute a scripted fake.
- **Control thread:** Serializes user commands. Printing checks the symbol status and copies the two maps and update ID under the same book mutex, then formats the copy outside the lock. A complete print/copy is O(N).

The stream is subscribed to before fetching the initial REST depth snapshot, so incoming events can be buffered. The worker discards stale updates, validates sequence continuity and sets absolute price-level quantities (zero quantity deletes the level). When it detects a gap, it marks the symbol as recovering, fetches a new snapshot without holding the book mutex, swaps in the rebuilt book and reconciles the buffered events. Printing becomes available again only after successful reconciliation. A worker gives up after three consecutive unsuccessful gap-recovery attempts; a failed snapshot request or malformed price level also terminates the symbol instead of exposing a partially updated book.

## Testing

Run the entire offline suite after building:

```sh
ctest --test-dir build -j 8 --output-on-failure
```

The suite uses a vendored doctest header and a fake network connector. It includes unit tests, integration tests, concurrency and stress tests, CLI tests and end-to-end tests. An independent reference model checks the reconstructed order book against simulated exchange data.

Examples of running specific subsets:

```sh
ctest --test-dir build -L unit --output-on-failure
ctest --test-dir build -L concurrency --output-on-failure
ctest --test-dir build -L stress --output-on-failure
ctest --test-dir build -L concurrency --repeat until-fail:20 --output-on-failure
```

To enable the optional live Binance tests, reconfigure the existing build:

```sh
cmake -S . -B build -DCLOB_LIVE_TESTS=ON
cmake --build build --parallel
ctest --test-dir build -L live --output-on-failure
```

See [tests/README.md](tests/README.md) for the detailed testing strategy, test categories, coverage and mutation-testing methodology, and AddressSanitizer, UndefinedBehaviorSanitizer and ThreadSanitizer instructions.

## Logging and monitoring

The application uses the Binance connector logger. CLI output goes to stdout and log messages go to stderr, so logs can be collected separately:

```sh
./build/clob -l 5000 -L d 2>clob.log
```

In a separate terminal:

```sh
tail -f clob.log
```

The following events support monitoring and troubleshooting:

| Log event | What it measures or indicates |
|---|---|
| `event_received` | Event update-ID range, exchange timestamp, local receipt timestamp and pending queue size. |
| `batch_applied` | Applied event count, previous/final update ID, processing duration and completion timestamp. |
| `snapshot_fetched` / `snapshot_applied` | REST fetch latency and local snapshot construction/application time. |
| `event_discarded` / `update_gap` | Invalid or stale input and loss of sequence continuity. |
| `recovery_attempt` / `recovery_complete` | Recovery frequency, attempts and recovery duration. |
| `worker_failed` | A symbol stopped updating and requires attention. |

Per-event and per-batch timing messages are emitted at Debug level; use `-L d` to capture them. Compare processing latency (including upper percentiles), receive-to-apply latency, queue size, stream freshness and recovery failures to assess behavior. The logs provide the measurements; automated dashboards and alerting are outside the current scope.

## Scope and limitations

- The book represents price-level liquidity visible from the selected initial snapshot and later updates. Unchanged levels outside the initial snapshot are not known; a deeper snapshot costs more time, memory and API request weight.
- State is in memory and rebuilt from Binance on startup or gap detection. There is no durable storage or event replay.
- One WebSocket connection and one book worker are used per symbol. A combined stream, bounded queues, a shared recovery rate limiter and pooled workers would be useful for larger watchlists.
- A quiet or stalled stream is not independently marked stale without a detected gap; automatic freshness monitoring and a bounded backlog policy are future improvements.
- The Book's public API assumes a single control thread, and removal or shutdown may wait for an in-flight recovery REST request.

For protocol details, see Binance's [local order book guide](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly) and [order book REST endpoint](https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints#order-book). The accompanying design document contains the full architecture and trade-off discussion.
