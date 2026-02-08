from __future__ import annotations

import argparse
import asyncio
import csv
import time
from dataclasses import dataclass
from typing import List

import httpx


@dataclass
class Sample:
    timestamp: float
    latency_ms: float
    status_code: int


def _parse_args() -> argparse.Namespace:
    # Parse CLI arguments for load generation settings.
    parser = argparse.ArgumentParser(description="Overload benchmark for /summary.")
    parser.add_argument("--url", required=True, help="Target URL for /summary.")
    parser.add_argument("--rps", type=int, default=50, help="Requests per second.")
    parser.add_argument("--duration", type=int, default=30, help="Duration in seconds.")
    parser.add_argument("--concurrency", type=int, default=20, help="Max concurrent requests.")
    parser.add_argument("--out", default="benchmarks/overload.csv", help="Output CSV path.")
    return parser.parse_args()


async def _send_one(client: httpx.AsyncClient, url: str, sem: asyncio.Semaphore) -> Sample:
    # Send one request and record its latency and status.
    async with sem:
        start = time.perf_counter()
        resp = await client.get(url)
        latency_ms = (time.perf_counter() - start) * 1000.0
        return Sample(timestamp=time.time(), latency_ms=latency_ms, status_code=resp.status_code)


async def _run_load(url: str, rps: int, duration: int, concurrency: int) -> List[Sample]:
    # Run a simple constant-rate load test and collect samples.
    samples: List[Sample] = []
    sem = asyncio.Semaphore(concurrency)
    async with httpx.AsyncClient(timeout=5.0) as client:
        start = time.time()
        while time.time() - start < duration:
            batch = []
            for _ in range(rps):
                batch.append(asyncio.create_task(_send_one(client, url, sem)))
                await asyncio.sleep(1.0 / max(1, rps))
            for task in batch:
                samples.append(await task)
    return samples


def _write_csv(path: str, samples: List[Sample]) -> None:
    # Write benchmark samples to CSV for plotting.
    with open(path, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["timestamp", "latency_ms", "status_code"])
        for sample in samples:
            writer.writerow([sample.timestamp, sample.latency_ms, sample.status_code])


def main() -> None:
    # Run the benchmark and persist results to CSV.
    args = _parse_args()
    samples = asyncio.run(_run_load(args.url, args.rps, args.duration, args.concurrency))
    _write_csv(args.out, samples)
    print(f"Wrote {len(samples)} samples to {args.out}")


if __name__ == "__main__":
    main()
