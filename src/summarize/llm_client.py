from __future__ import annotations

import os
import asyncio
from typing import Dict, Optional

from .schema import Summary


class LLMClient:
    async def summarize(self, symbol: str, features: Dict[str, Optional[float]]) -> Summary:
        # Return a structured summary for the given symbol and features.
        raise NotImplementedError


class MockLLMClient(LLMClient):
    def __init__(self, latency_ms: float) -> None:
        # Simulate LLM latency in milliseconds for load testing.
        self._latency_ms = latency_ms

    async def summarize(self, symbol: str, features: Dict[str, Optional[float]]) -> Summary:
        # Produce a deterministic Summary with a simulated delay.
        await asyncio.sleep(self._latency_ms / 1000.0)
        mid = features.get("price")
        ret_1m = features.get("return_1m")
        spread_bps = features.get("spread_bps")
        volume_per_sec = features.get("volume_per_sec")

        headline = f"{symbol} steady; mid {mid}, spread {spread_bps} bps."
        bullets = [
            f"1m return {ret_1m}",
            f"Volume/sec {volume_per_sec}",
        ]
        risks = []
        if features.get("anomaly"):
            risks.append("Anomaly flag raised: return/volume elevated.")
        return Summary(headline=headline, bullets=bullets, risks=risks)


def get_llm_client() -> Optional[LLMClient]:
    # Create an LLM client based on environment configuration.
    enabled = os.getenv("LLM_ENABLED", "false").lower() == "true"
    if not enabled:
        return None

    provider = os.getenv("LLM_PROVIDER", "mock").lower()
    if provider == "mock":
        latency_ms = float(os.getenv("LLM_LATENCY_MS", "120"))
        return MockLLMClient(latency_ms=latency_ms)

    raise ValueError(f"Unsupported LLM_PROVIDER: {provider}")
