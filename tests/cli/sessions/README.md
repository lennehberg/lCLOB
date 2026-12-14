# Golden CLI sessions

Each `<name>.in` is piped into the real `clob` executable; its stdout must equal `<name>.out` byte
for byte and it must exit with status 0 (`../run_cli_session.cmake`, registered by
`tests/CMakeLists.txt` as `CLI binary session - <name>`, label `cli`). Optional files:
`<name>.args` (command-line arguments, one per line), `<name>.status` (the expected exit status
instead of 0) and `<name>.err` (the expected stderr; without it stderr is not compared, since the
connector logs there). Every `.out` of a session that starts the CLI begins with the welcome line
and the help line. The sessions use only commands that never touch the network (no `a`): the
real executable uses the real Binance connector.

| Session | What it checks | How (input) |
|---------|----------------|-------------|
| `help_and_quit` | `h` prints the help line; `q` prints `quitting...` and exits 0 | `h`, `q` |
| `unknown_symbols` | `l` on an empty watchlist prints an empty line; `p` and `r` of a symbol that is not watched print their "not in book" / "not in watchlist" messages | `l`, `p BTCUSDT`, `r BTCUSDT`, `q` |
| `invalid_commands` | unknown tokens, upper-case letters and whole words are each reported as `Invalid command <token>` | `x`, `A`, `add`, `quit`, `q` |
| `split_lines` | a command and its symbol may be separated by newlines, blank lines, spaces and tabs (whitespace-separated input) | `p` / blank line / `   BTCUSDT`, `r` / `\tETHUSDT`, `q` |
| `eof_without_quit` | end of input without `q` ends the program normally (exit 0, nothing after the last answer) | `h`, `l`, then EOF |
| `eof_after_command` | a command whose symbol never comes (EOF right after `p`) prints nothing and exits 0 | `l`, `p` without a newline, then EOF |
| `crlf` | Windows line endings work (`\r` is whitespace to the token reader) | `h`, `l`, `p BTCUSDT`, `q`, all with `\r\n` |
| `input_after_quit` | nothing after `q` is executed | `q`, `h`, `l` |
| `empty_input` | empty input prints only the welcome text and exits 0 | (empty) |
| `depth_limit_5000` | `-l 5000` is accepted and the CLI runs as usual | arguments `-l 5000`; `h`, `q` |
| `invalid_depth_limit` | an unsupported limit is rejected before the CLI starts: the problem and the usage on stdout (no welcome), nothing on stderr, exit status 1 | arguments `-l 50`; `h`, `q` (never read) |
