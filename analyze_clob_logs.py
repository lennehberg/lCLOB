#!/usr/bin/env python3
"""Summarize CLOB's structured -L d logs using only the Python standard library.

Examples:
    python3 analyze_clob_logs.py clob.log
    python3 analyze_clob_logs.py perf-100.log perf-5000.log > performance.md
    python3 analyze_clob_logs.py clob.log --min-events 100 --max-p95-apply-ms 20

Latency from receipt to application is measured for the last event of each
nonempty batch, not for every member of a larger batch. A match must be unique
by (symbol, final update ID) across the complete log; ambiguous matches are
excluded. This also works if receipt and application lines arrive out of order.
"""

from __future__ import annotations

import argparse
import math
import re
import statistics
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path


LINE = re.compile(r"^\[[^\]]+\]\s+\[binance\]\s+\[[^\]]+\]\s+(\S+)\s+(\w+)(?:=([^\s]+))?(?:\s+(.*))?$")
PAIR = re.compile(r"(?:^|\s)(\w+)=([^\s]+)")
EVENTS = {
    "event_received", "batch_applied", "snapshot_fetched", "snapshot_applied",
    "event_discarded", "update_gap", "recovery_attempt", "recovery_complete",
    "worker_failed", "add_failed", "symbol_added", "symbol_removed",
}
METRICS = (
    ("apply", "Batch processing (ms)"),
    ("local", "Callback to batch completion (ms)"),
    ("exchange_receipt", "Exchange timestamp to callback (ms)"),
    ("exchange_apply", "Exchange timestamp to batch completion (ms)"),
    ("pending", "Pending deque depth (events)"),
    ("batch_size", "Nonempty batch size (events)"),
    ("snapshot_fetch", "Snapshot fetch (ms)"),
    ("snapshot_apply", "Snapshot construction/application (ms)"),
    ("recovery", "Successful recovery (ms)"),
)


@dataclass(frozen=True)
class Record:
    symbol: str
    event: str
    data: dict[str, str]


@dataclass
class Summary:
    metrics: dict[str, list[float]] = field(default_factory=lambda: defaultdict(list))
    counts: Counter = field(default_factory=Counter)
    discards: Counter = field(default_factory=Counter)
    snapshot_depths: Counter = field(default_factory=Counter)
    timestamps: list[int] = field(default_factory=list)
    received: int = 0
    applied: int = 0
    empty_batches: int = 0
    malformed: int = 0
    clock_anomalies: int = 0

    @property
    def nonempty_batches(self) -> int:
        return len(self.metrics["apply"])

    @property
    def matches(self) -> int:
        return len(self.metrics["local"])

    @property
    def duration(self) -> float:
        return (max(self.timestamps) - min(self.timestamps)) / 1000 if self.timestamps else 0.0

    @property
    def match_pct(self) -> float | None:
        return 100 * self.matches / self.nonempty_batches if self.nonempty_batches else None


def read_log(path: Path) -> list[Record]:
    records = []
    with path.open(encoding="utf-8", errors="replace") as log:
        for line in log:
            match = LINE.match(line.rstrip("\r\n"))
            if match:
                symbol, event, attached_value, data = match.groups()
                if event in EVENTS:
                    fields = dict(PAIR.findall(data or ""))
                    # The recovery-attempt message is emitted as recovery_attempt=1.
                    if attached_value is not None:
                        fields[event] = attached_value
                    records.append(Record(symbol, event, fields))
    return records


def nonnegative(value: str) -> float:
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise ValueError("invalid measurement")
    return number


def summarize(records: list[Record]) -> Summary:
    result = Summary()
    receipts = defaultdict(list)
    batches = []
    end_ids = Counter()

    def latency(metric: str, duration: int) -> None:
        # Wall-clock timestamps may jump or be skewed against the exchange.
        if duration >= 0:
            result.metrics[metric].append(duration)
        else:
            result.clock_anomalies += 1

    for record in records:
        event, data = record.event, record.data
        result.counts[event] += 1
        try:
            if event == "event_received":
                end_id = int(data["u"])
                received, exchange = int(data["received_ms"]), int(data["exchange_ms"])
                pending = int(data["pending"])
                if received < 0 or pending < 0:
                    raise ValueError("invalid receipt")
                result.received += 1
                result.timestamps.append(received)
                result.metrics["pending"].append(pending)
                if exchange > 0:
                    latency("exchange_receipt", received - exchange)
                if end_id >= 0:
                    receipts[(record.symbol, end_id)].append((received, exchange))

            elif event == "batch_applied":
                count, end_id = int(data["events"]), int(data["last_id"])
                applied_at = int(data["applied_ms"])
                elapsed = nonnegative(data["elapsed_ms"])
                if count < 0 or applied_at < 0 or (count and end_id < 0):
                    raise ValueError("invalid batch")
                result.timestamps.append(applied_at)
                result.applied += count
                if count:
                    result.metrics["apply"].append(elapsed)
                    result.metrics["batch_size"].append(count)
                    key = (record.symbol, end_id)
                    batches.append((key, applied_at))
                    end_ids[key] += 1
                else:
                    # Empty reconciliations must not artificially lower latency percentiles.
                    result.empty_batches += 1

            elif event == "snapshot_fetched":
                result.metrics["snapshot_fetch"].append(nonnegative(data["elapsed_ms"]))
            elif event == "snapshot_applied":
                elapsed = nonnegative(data["elapsed_ms"])
                bids, asks = int(data["bids"]), int(data["asks"])
                if bids < 0 or asks < 0:
                    raise ValueError("invalid snapshot depth")
                result.metrics["snapshot_apply"].append(elapsed)
                result.snapshot_depths[(bids, asks)] += 1
            elif event == "recovery_complete":
                result.metrics["recovery"].append(nonnegative(data["elapsed_ms"]))
            elif event == "event_discarded":
                result.discards[data.get("reason", "unknown")] += 1
        except (KeyError, ValueError):
            result.malformed += 1

    # The callback logs after notifying the worker, so log line order is not a
    # reliable causal order. Match after reading the complete file instead.
    for key, applied_at in batches:
        candidates = receipts.get(key, [])
        if len(candidates) != 1 or end_ids[key] != 1:
            continue
        received, exchange = candidates[0]
        if applied_at < received:
            result.clock_anomalies += 1
            continue
        latency("local", applied_at - received)
        if exchange > 0:
            latency("exchange_apply", applied_at - exchange)
    return result


def percentile(values: list[float], p: float) -> float | None:
    """Nearest-rank percentile; returns None when there are no observations."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(p * len(ordered)) - 1)]


def fmt(value: float | None, digits: int = 3) -> str:
    return "N/A" if value is None else f"{value:.{digits}f}"


def p95(summary: Summary, name: str) -> float | None:
    return percentile(summary.metrics[name], 0.95)


def maximum(values: list[float]) -> float | None:
    return max(values) if values else None


def print_report(path: Path, overall: Summary, symbols: dict[str, Summary]) -> None:
    print(f"## {path.name}")
    print()
    print(f"- Stream messages received: **{overall.received:,}**")
    print(f"- Events in applied batches: **{overall.applied:,}**")
    print(f"- Nonempty batches: {overall.nonempty_batches:,}; empty reconciliations: {overall.empty_batches:,}")
    print(f"- Recorded activity span: {fmt(overall.duration or None, 2)} s")
    if overall.timestamps:
        try:
            start = datetime.fromtimestamp(min(overall.timestamps) / 1000, timezone.utc)
            end = datetime.fromtimestamp(max(overall.timestamps) / 1000, timezone.utc)
            print(f"- Activity window (UTC): {start.isoformat(timespec='seconds')} to {end.isoformat(timespec='seconds')}")
        except (OverflowError, OSError, ValueError):
            # A malformed or synthetic epoch outside datetime's range cannot label a window.
            pass
    rate = overall.applied / overall.duration if overall.duration else None
    print(f"- Observed applied event rate: {fmt(rate, 2)} events/s (not maximum capacity)")
    matched = f"{overall.match_pct:.1f}%" if overall.match_pct is not None else "N/A"
    print(f"- Unique callback-to-batch matches: {overall.matches}/{overall.nonempty_batches} ({matched})")
    if overall.snapshot_depths:
        depths = ", ".join(f"{b:,} bids / {a:,} asks (x{n})"
                           for (b, a), n in sorted(overall.snapshot_depths.items()))
        print(f"- Snapshot rows returned: {depths}")
    print()
    print("| Metric | Samples | Median | P95 | P99 | Max |")
    print("|---|---:|---:|---:|---:|---:|")
    for key, label in METRICS:
        values = overall.metrics[key]
        if values:
            print(f"| {label} | {len(values):,} | {fmt(statistics.median(values))} | "
                  f"{fmt(percentile(values, 0.95))} | {fmt(percentile(values, 0.99))} | "
                  f"{fmt(max(values))} |")
        else:
            print(f"| {label} | 0 | N/A | N/A | N/A | N/A |")
    print()
    print("| Symbol | Received | Applied | P95 batch (ms) | P95 local tail (ms) | Max pending | Gaps | Failures |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for symbol, s in sorted(symbols.items()):
        print(f"| {symbol} | {s.received:,} | {s.applied:,} | {fmt(p95(s, 'apply'))} | "
              f"{fmt(p95(s, 'local'))} | {fmt(maximum(s.metrics['pending']), 0)} | "
              f"{s.counts['update_gap']} | {s.counts['worker_failed']} |")
    print()
    c = overall.counts
    print(f"- Gap detections: {c['update_gap']}; recovery attempts: {c['recovery_attempt']}; "
          f"completed recoveries: {c['recovery_complete']}")
    print(f"- Worker failures: {c['worker_failed']}; unsuccessful symbol adds: {c['add_failed']}")
    if overall.discards:
        print("- Discarded events: " + ", ".join(f"{reason}={count}" for reason, count in sorted(overall.discards.items())))
    if not overall.received:
        print("- Warning: no receipt measurements found. Capture with `-L d`.")
    if not overall.metrics["recovery"]:
        print("- No successful recovery timing samples; recovery latency was not measured in this run.")
    if overall.matches != overall.nonempty_batches:
        print("- Warning: missing, duplicate or ambiguous receipt/batch matches were excluded from matched latency.")
    if overall.malformed or overall.clock_anomalies:
        print(f"- Warning: {overall.malformed} malformed recognized records; "
              f"{overall.clock_anomalies} negative clock differences excluded.")
    print()


def check_thresholds(summary: Summary, args: argparse.Namespace) -> bool:
    checks = [
        ("Minimum applied events", summary.applied, args.min_events, ">="),
        ("Maximum P95 batch processing (ms)", p95(summary, "apply"), args.max_p95_apply_ms, "<="),
        ("Maximum P95 callback-to-batch (ms)", p95(summary, "local"), args.max_p95_local_ms, "<="),
        ("Maximum observed pending depth", maximum(summary.metrics["pending"]), args.max_pending, "<="),
        ("Maximum worker failures", summary.counts["worker_failed"], args.max_worker_failures, "<="),
        ("Minimum matched batch percentage", summary.match_pct, args.min_match_pct, ">="),
        ("Maximum P95 successful recovery (ms)", p95(summary, "recovery"), args.max_p95_recovery_ms, "<="),
    ]
    active = [entry for entry in checks if entry[2] is not None]
    if not active:
        return True
    print("### User-defined acceptance criteria")
    print()
    print("| Criterion | Observed | Target | Result |")
    print("|---|---:|---:|---|")
    all_passed = True
    for name, observed, target, direction in active:
        passed = observed is not None and (
            observed >= target if direction == ">=" else observed <= target
        )
        all_passed &= passed
        print(f"| {name} | {fmt(observed)} | {direction} {target:g} | {'PASS' if passed else 'FAIL'} |")
    print()
    return all_passed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("logs", type=Path, nargs="+", help="one or more CLOB log files")
    parser.add_argument("--min-events", type=int, help="minimum events in applied batches")
    parser.add_argument("--max-p95-apply-ms", type=float, help="upper bound on P95 nonempty batch duration")
    parser.add_argument("--max-p95-local-ms", type=float, help="upper bound on P95 matched callback-to-batch latency")
    parser.add_argument("--max-pending", type=int, help="upper bound on sampled pending deque depth")
    parser.add_argument("--max-worker-failures", type=int, help="upper bound on worker failure count")
    parser.add_argument("--min-match-pct", type=float, help="minimum percentage of nonempty batches matched to a unique receipt")
    parser.add_argument("--max-p95-recovery-ms", type=float, help="upper bound on P95 successful recovery duration")
    args = parser.parse_args()
    for name, value in vars(args).items():
        if name != "logs" and value is not None and (not math.isfinite(value) or value < 0):
            parser.error(f"{name.replace('_', '-')} must be a finite nonnegative number")
    if args.min_match_pct is not None and args.min_match_pct > 100:
        parser.error("--min-match-pct cannot exceed 100")
    return args


def main() -> int:
    args = parse_args()
    success = True
    summaries = []
    print("# CLOB performance report\n")
    for path in args.logs:
        try:
            records = read_log(path)
        except OSError as error:
            print(f"Cannot read {path}: {error}", file=sys.stderr)
            return 2
        if not records:
            print(f"No structured CLOB records found in {path}; check the file and logging level.", file=sys.stderr)
            return 2
        by_symbol = defaultdict(list)
        for record in records:
            by_symbol[record.symbol].append(record)
        overall = summarize(records)
        symbols = {symbol: summarize(group) for symbol, group in by_symbol.items()}
        print_report(path, overall, symbols)
        success &= check_thresholds(overall, args)
        summaries.append((path, overall))
    if len(summaries) > 1:
        print("## Comparison\n")
        print("| Log | Applied events | P95 batch (ms) | P95 local tail (ms) | Max pending | Worker failures |")
        print("|---|---:|---:|---:|---:|---:|")
        for path, s in summaries:
            print(f"| {path.name} | {s.applied:,} | {fmt(p95(s, 'apply'))} | {fmt(p95(s, 'local'))} | "
                  f"{fmt(maximum(s.metrics['pending']), 0)} | {s.counts['worker_failed']} |")
        print()
    print("*Method:* P95/P99 use nearest rank; empty batches are excluded from batch processing "
          "latency. Local latency matches the final event in each nonempty batch only, using the "
          "symbol and final update ID. Exchange-timestamp measurements include clock offset; "
          "pending depth excludes the worker's private batch. Live event rate is observed load, "
          "not maximum processing capacity. Thresholds are user-defined and checked for each log overall; "
          "a metric with no samples cannot satisfy a configured threshold.*")
    return 0 if success else 1


if __name__ == "__main__":
    raise SystemExit(main())
