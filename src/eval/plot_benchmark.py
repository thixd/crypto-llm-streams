from __future__ import annotations

import argparse
import csv
from collections import defaultdict
from typing import Dict, List, Tuple

import matplotlib.pyplot as plt


def _parse_args() -> argparse.Namespace:
    # Parse CLI arguments for plotting.
    parser = argparse.ArgumentParser(description="Plot benchmark latency over time.")
    parser.add_argument("--input", default="benchmarks/overload.csv", help="Input CSV path.")
    parser.add_argument("--output", default="benchmarks/overload.png", help="Output PNG path.")
    return parser.parse_args()


def _read_csv(path: str) -> List[Tuple[float, float]]:
    # Read timestamp/latency pairs from CSV.
    rows: List[Tuple[float, float]] = []
    with open(path, "r", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            rows.append((float(row["timestamp"]), float(row["latency_ms"])))
    return rows


def _aggregate_by_second(rows: List[Tuple[float, float]]) -> Dict[int, List[float]]:
    # Bucket latency samples by second for summary plots.
    buckets: Dict[int, List[float]] = defaultdict(list)
    for ts, latency in rows:
        buckets[int(ts)].append(latency)
    return buckets


def _percentile(values: List[float], q: float) -> float:
    # Compute percentile q (0-1) for a list of values.
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, int(q * (len(ordered) - 1))))
    return ordered[idx]


def _plot(buckets: Dict[int, List[float]], output: str) -> None:
    # Plot p50 and p95 latency per second.
    seconds = sorted(buckets.keys())
    p50 = [_percentile(buckets[s], 0.50) for s in seconds]
    p95 = [_percentile(buckets[s], 0.95) for s in seconds]

    plt.figure(figsize=(10, 5))
    plt.plot(seconds, p50, label="p50 ms")
    plt.plot(seconds, p95, label="p95 ms")
    plt.xlabel("time (s)")
    plt.ylabel("latency (ms)")
    plt.title("/summary latency over time")
    plt.legend()
    plt.tight_layout()
    plt.savefig(output)


def main() -> None:
    # Load CSV data and create a latency plot.
    args = _parse_args()
    rows = _read_csv(args.input)
    buckets = _aggregate_by_second(rows)
    _plot(buckets, args.output)
    print(f"Saved plot to {args.output}")


if __name__ == "__main__":
    main()
