from __future__ import annotations

import asyncio
import contextlib
import os
import time
from typing import Dict, List, Optional

from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import Counter, Gauge, Histogram, CONTENT_TYPE_LATEST, generate_latest

from src.ingest.binance_ws import SymbolState, _build_states, _build_streams, _consume
from src.scheduler.controller import AIMDConfig, AIMDController, AsyncLimiter, LatencyTracker
from src.summarize.cache import TTLCache
from src.summarize.llm_client import get_llm_client, LLMClient
from src.summarize.schema import Summary
from src.summarize.template import template_summary


LATENCY_HIST_MS = Histogram(
    "summary_latency_ms",
    "Latency of /summary in milliseconds.",
    buckets=(5, 10, 20, 50, 100, 200, 500, 1000),
)
QUEUE_DEPTH_GAUGE = Gauge("summary_queue_depth", "Number of requests waiting for a slot.")
SLO_VIOLATIONS = Counter("summary_slo_violations_total", "Count of SLO violations.")
QUALITY_LEVELS = Counter(
    "summary_quality_level_total",
    "Count of responses by quality level.",
    labelnames=("level",),
)


def _env_symbols() -> List[str]:
    # Read tracked symbols from the environment, defaulting to BTCUSDT.
    raw = os.getenv("SYMBOLS", "BTCUSDT")
    return [symbol.strip().upper() for symbol in raw.split(",") if symbol.strip()]


def _env_window_sec() -> float:
    # Read the rolling window size in seconds from the environment.
    return float(os.getenv("WINDOW_SEC", "60"))


def _env_ws_base() -> str:
    # Read the websocket base URL from the environment.
    return os.getenv("WS_BASE", "wss://stream.binance.com:9443")


def _mid_price(state: SymbolState) -> Optional[float]:
    # Prefer mid from order book; fall back to last trade if needed.
    if state.book.mid is not None:
        return state.book.mid
    stats = state.trades.snapshot(time.time())
    return stats.last_price


def _spread_bps(state: SymbolState) -> Optional[float]:
    # Spread in basis points relative to mid price.
    if state.book.spread is None:
        return None
    mid = state.book.mid
    if mid is None or mid == 0:
        return None
    return (state.book.spread / mid) * 10_000.0


def _return_1m(state: SymbolState) -> Optional[float]:
    # Compute 1m return using the first and last trade in the rolling window.
    stats = state.trades.snapshot(time.time())
    if stats.first_price is None or stats.last_price is None:
        return None
    if stats.first_price == 0:
        return None
    return (stats.last_price / stats.first_price) - 1.0


def _volume_per_sec(state: SymbolState, window_sec: float) -> float:
    # Convert rolling volume to per-second volume.
    stats = state.trades.snapshot(time.time())
    return stats.volume / window_sec if window_sec > 0 else 0.0


def _anomaly_flag(state: SymbolState, window_sec: float) -> bool:
    # Deterministic rule: flag if 1m return magnitude is large and volume is elevated.
    ret = _return_1m(state)
    vol_per_sec = _volume_per_sec(state, window_sec)
    if ret is None:
        return False
    return abs(ret) >= 0.002 and vol_per_sec >= 0.5


def _env_float(name: str, default: float) -> float:
    # Read a float environment variable with a default fallback.
    return float(os.getenv(name, str(default)))


def _env_int(name: str, default: int) -> int:
    # Read an int environment variable with a default fallback.
    return int(os.getenv(name, str(default)))


def _env_cache_ttl() -> float:
    # Read summary cache TTL in seconds to avoid request storms.
    return float(os.getenv("LLM_CACHE_TTL_SEC", "2.0"))


def _feature_snapshot(state: SymbolState, window_sec: float) -> Dict[str, Optional[float]]:
    # Build a feature dict used by template/LLM summarizers.
    return {
        "price": _mid_price(state),
        "return_1m": _return_1m(state),
        "spread_bps": _spread_bps(state),
        "volume_per_sec": _volume_per_sec(state, window_sec),
        "anomaly": _anomaly_flag(state, window_sec),
    }


async def _summarize(
    llm_client: Optional[LLMClient],
    cache: TTLCache,
    symbol: str,
    features: Dict[str, Optional[float]],
    quality: str,
) -> Summary:
    # Choose template or LLM summary based on quality and availability.
    if quality != "L2" or llm_client is None:
        return template_summary(symbol, features)

    cache_key = f"{symbol}:L2"
    cached = cache.get(cache_key)
    if cached is not None:
        return cached

    summary = await llm_client.summarize(symbol, features)
    validated = Summary.model_validate(summary)
    cache.set(cache_key, validated)
    return validated


def create_app() -> FastAPI:
    # Build the FastAPI app along with background ingest + scheduler tasks.
    app = FastAPI(title="Crypto Summary API", version="0.1.0")

    symbols = _env_symbols()
    window_sec = _env_window_sec()
    ws_base = _env_ws_base()
    states: Dict[str, SymbolState] = _build_states(symbols, window_sec)
    url = f"{ws_base}/stream?streams={_build_streams(symbols)}"

    latency_tracker = LatencyTracker(max_samples=2000)
    limiter = AsyncLimiter(limit=_env_int("CONCURRENCY_START", 8))
    aimd_config = AIMDConfig(
        target_p95_ms=_env_float("SLO_P95_MS", 100.0),
        control_interval_sec=_env_float("CONTROL_INTERVAL_SEC", 5.0),
        min_limit=_env_int("CONCURRENCY_MIN", 2),
        max_limit=_env_int("CONCURRENCY_MAX", 32),
        beta=_env_float("AIMD_BETA", 0.7),
    )
    queue_soft_limit = _env_int("QUEUE_SOFT_LIMIT", 5)
    controller = AIMDController(limiter, latency_tracker, aimd_config, queue_soft_limit)
    summary_cache = TTLCache(ttl_sec=_env_cache_ttl())
    llm_client = get_llm_client()

    @app.on_event("startup")
    async def _startup() -> None:
        # Start websocket ingest and the AIMD controller in the background.
        app.state.ingest_task = asyncio.create_task(
            _consume(url, states, window_sec, debug=False)
        )
        app.state.controller_task = asyncio.create_task(controller.run())
        app.state.states = states
        app.state.window_sec = window_sec
        app.state.limiter = limiter
        app.state.latency_tracker = latency_tracker
        app.state.aimd_config = aimd_config
        app.state.queue_soft_limit = queue_soft_limit
        app.state.summary_cache = summary_cache
        app.state.llm_client = llm_client

    @app.on_event("shutdown")
    async def _shutdown() -> None:
        # Cancel background tasks gracefully on shutdown.
        task = getattr(app.state, "ingest_task", None)
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        controller_task = getattr(app.state, "controller_task", None)
        if controller_task is not None:
            controller.stop()
            controller_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await controller_task

    @app.get("/summary")
    async def summary(symbol: str = Query(..., description="Symbol, e.g. BTCUSDT")) -> dict:
        # Serve deterministic summary fields with overload-aware degradation.
        symbol = symbol.upper()
        state = states.get(symbol)
        if state is None:
            raise HTTPException(status_code=404, detail="symbol not tracked")

        QUEUE_DEPTH_GAUGE.set(limiter.queue_depth())
        start = time.perf_counter()
        await limiter.acquire()
        quality = "L2"
        if limiter.queue_depth() > queue_soft_limit or limiter.in_flight() >= limiter.limit():
            quality = "L0"
        try:
            now = time.time()
            stats = state.trades.snapshot(now)
            features = _feature_snapshot(state, window_sec)
            summary = await _summarize(llm_client, summary_cache, symbol, features, quality)

            response = {
                "symbol": symbol,
                "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
                "price": features["price"],
                "return_1m": features["return_1m"],
                "spread_bps": features["spread_bps"],
                "volume_per_sec": features["volume_per_sec"],
                "anomaly": features["anomaly"],
                "quality": quality,
                "summary": summary.model_dump(),
                "window_sec": window_sec,
                "trade_count_60s": stats.count,
            }
        finally:
            await limiter.release()

        elapsed_ms = (time.perf_counter() - start) * 1000.0
        latency_tracker.add(elapsed_ms)
        LATENCY_HIST_MS.observe(elapsed_ms)
        QUALITY_LEVELS.labels(level=quality).inc()
        if elapsed_ms > aimd_config.target_p95_ms:
            SLO_VIOLATIONS.inc()

        return response

    @app.get("/healthz")
    async def healthz() -> dict:
        # Provide a lightweight health check for liveness probes.
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        # Expose Prometheus metrics for latency, queue depth, SLO, and quality counts.
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


app = create_app()
