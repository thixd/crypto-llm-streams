from __future__ import annotations

import asyncio
import json
import os
from typing import Dict, Optional

import httpx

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


class OllamaChatClient(LLMClient):
    def __init__(self, base_url: str, model: str) -> None:
        # Configure the Ollama base URL and target model.
        self._base_url = base_url.rstrip("/")
        self._model = model

    async def summarize(self, symbol: str, features: Dict[str, Optional[float]]) -> Summary:
        # Call Ollama's /api/chat endpoint and parse a Summary from JSON content.
        prompt = (
            "You are a market summarizer. Return ONLY a JSON object with keys "
            "headline (string), bullets (array of strings), risks (array of strings).\n"
            f"Symbol: {symbol}\n"
            f"Features: {features}\n"
            "Summarize the market state for the last minute."
        )
        payload = {
            "model": self._model,
            "messages": [{"role": "user", "content": prompt}],
            "stream": False,
            "format": "json",
        }
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.post(f"{self._base_url}/api/chat", json=payload)
            response.raise_for_status()
            data = response.json()
        content = data.get("message", {}).get("content", "")
        summary_data = _extract_json(content)
        return Summary.model_validate(summary_data)


def _extract_json(text: str) -> dict:
    # Extract and parse the first JSON object found in a text response.
    if not text:
        raise ValueError("Empty response content from Ollama.")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        start = text.find("{")
        end = text.rfind("}")
        if start == -1 or end == -1 or end <= start:
            raise ValueError("Failed to locate JSON object in Ollama response.")
        return json.loads(text[start : end + 1])


def get_llm_client() -> Optional[LLMClient]:
    # Create an LLM client based on environment configuration.
    enabled = os.getenv("LLM_ENABLED", "false").lower() == "true"
    if not enabled:
        return None

    provider = os.getenv("LLM_PROVIDER", "mock").lower()
    if provider == "mock":
        latency_ms = float(os.getenv("LLM_LATENCY_MS", "120"))
        return MockLLMClient(latency_ms=latency_ms)
    if provider == "ollama":
        model = os.getenv("LLM_MODEL")
        if not model:
            raise ValueError("LLM_MODEL must be set for LLM_PROVIDER=ollama.")
        base_url = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434")
        return OllamaChatClient(base_url=base_url, model=model)

    raise ValueError(f"Unsupported LLM_PROVIDER: {provider}")
