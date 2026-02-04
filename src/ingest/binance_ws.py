from __future__ import annotations

import argparse
import asyncio
import json
import time
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional

import websockets

from .ring_buffer import TradeRingBuffer, TradeStats


@dataclass
class BookState:
    mid: Optional[float] = None
    spread: Optional[float] = None
    updated_ts: Optional[float] = None


@dataclass
class SymbolState:
    symbol: str
    book: BookState
    trades: TradeRingBuffer


def _build_streams(symbols: Iterable[str]) -> str:
    parts: List[str] = []
    for symbol in symbols:
        lower = symbol.lower()
        parts.append(f"{lower}@bookTicker")
        parts.append(f"{lower}@depth5@100ms")
        parts.append(f"{lower}@aggTrade")
    return "/".join(parts)


def _float(value: str | float | int | None) -> Optional[float]:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _best_from_depth(side: object) -> Optional[float]:
    if not isinstance(side, list) or not side:
        return None
    first = side[0]
    if not isinstance(first, (list, tuple)) or not first:
        return None
    return _float(first[0])


def _format_float(value: Optional[float], digits: int = 6) -> str:
    if value is None:
        return "-"
    return f"{value:.{digits}f}"


async def _printer(states: Dict[str, SymbolState], interval: float) -> None:
    while True:
        await asyncio.sleep(interval)
        now = time.time()
        lines = []
        for symbol, state in sorted(states.items()):
            stats = state.trades.snapshot(now)
            mid = state.book.mid
            spread = state.book.spread
            last_price = stats.last_price
            last_size = stats.last_size
            vwap = stats.vwap
            line = (
                f"{symbol} | mid={_format_float(mid)} "
                f"spread={_format_float(spread)} "
                f"last_trade={_format_float(last_price)}@{_format_float(last_size)} "
                f"trades_60s={stats.count} "
                f"vol_60s={_format_float(stats.volume)} "
                f"vwap_60s={_format_float(vwap)}"
            )
            lines.append(line)
        if lines:
            print(time.strftime("%Y-%m-%d %H:%M:%S"), "|", " | ".join(lines), flush=True)


async def _consume(
    url: str,
    states: Dict[str, SymbolState],
    window_sec: float,
    debug: bool,
) -> None:
    backoff = 1.0
    debug_remaining = 5 if debug else 0
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                backoff = 1.0
                async for message in ws:
                    payload = json.loads(message)
                    data = None
                    if isinstance(payload, dict):
                        if isinstance(payload.get("data"), dict):
                            data = payload["data"]
                        elif isinstance(payload.get("e"), str):
                            # Non-combined stream payloads send the event at top-level.
                            data = payload
                    if not isinstance(data, dict):
                        continue

                    if debug_remaining > 0:
                        event = data.get("e")
                        if event in ("bookTicker", "depthUpdate") or ("bids" in data or "asks" in data):
                            print("DEBUG depth/book payload:", data, flush=True)
                            debug_remaining -= 1

                    symbol = data.get("s")
                    if not symbol and isinstance(payload, dict):
                        stream = payload.get("stream")
                        if isinstance(stream, str) and "@" in stream:
                            symbol = stream.split("@", 1)[0].upper()
                    if not symbol or symbol not in states:
                        continue

                    event_type = data.get("e")
                    if event_type == "bookTicker":
                        bid = _float(data.get("b"))
                        ask = _float(data.get("a"))
                        if bid is None or ask is None:
                            continue
                        mid = (bid + ask) / 2.0
                        spread = ask - bid
                        states[symbol].book.mid = mid
                        states[symbol].book.spread = spread
                        states[symbol].book.updated_ts = time.time()
                        continue

                    # depth streams provide bids/asks arrays (either "bids"/"asks" or "b"/"a")
                    if event_type in (None, "depthUpdate"):
                        bid = _best_from_depth(data.get("bids") or data.get("b"))
                        ask = _best_from_depth(data.get("asks") or data.get("a"))
                        if bid is not None and ask is not None:
                            mid = (bid + ask) / 2.0
                            spread = ask - bid
                            states[symbol].book.mid = mid
                            states[symbol].book.spread = spread
                            states[symbol].book.updated_ts = time.time()
                            continue

                    if event_type == "aggTrade":
                        price = _float(data.get("p"))
                        size = _float(data.get("q"))
                        event_time_ms = data.get("E")
                        if price is None or size is None:
                            continue
                        ts = time.time()
                        if isinstance(event_time_ms, (int, float)):
                            ts = float(event_time_ms) / 1000.0
                        states[symbol].trades.push(ts, price, size)
        except Exception:
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, 30.0)


def _build_states(symbols: Iterable[str], window_sec: float) -> Dict[str, SymbolState]:
    states: Dict[str, SymbolState] = {}
    for symbol in symbols:
        states[symbol] = SymbolState(
            symbol=symbol,
            book=BookState(),
            trades=TradeRingBuffer(window_sec=window_sec),
        )
    return states


async def _run(
    symbols: List[str],
    window_sec: float,
    interval: float,
    ws_base: str,
    debug: bool,
) -> None:
    streams = _build_streams(symbols)
    url = f"{ws_base}/stream?streams={streams}"
    states = _build_states(symbols, window_sec)

    printer = asyncio.create_task(_printer(states, interval))
    try:
        await _consume(url, states, window_sec, debug)
    finally:
        printer.cancel()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest Binance websocket streams and print 60s feature snapshots.",
    )
    parser.add_argument(
        "--symbols",
        nargs="+",
        required=True,
        help="Symbols to track, e.g. BTCUSDT ETHUSDT",
    )
    parser.add_argument(
        "--window-sec",
        type=float,
        default=60.0,
        help="Rolling window size in seconds (default: 60).",
    )
    parser.add_argument(
        "--print-interval",
        type=float,
        default=1.0,
        help="Seconds between snapshot prints (default: 1).",
    )
    parser.add_argument(
        "--ws-base",
        default="wss://stream.binance.com:9443",
        help="Websocket base URL (default: wss://stream.binance.com:9443).",
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        help="Print a few raw book/depth payloads for troubleshooting.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    symbols = [symbol.upper() for symbol in args.symbols]
    asyncio.run(
        _run(symbols, args.window_sec, args.print_interval, args.ws_base, args.debug)
    )


if __name__ == "__main__":
    main()
