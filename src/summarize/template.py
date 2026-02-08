from __future__ import annotations

from typing import Dict, Optional

from .schema import Summary


def template_summary(symbol: str, features: Dict[str, Optional[float]]) -> Summary:
    # Build a deterministic summary from numeric features.
    mid = features.get("price")
    ret_1m = features.get("return_1m")
    spread_bps = features.get("spread_bps")
    volume_per_sec = features.get("volume_per_sec")

    headline = f"{symbol} mid {mid} spread_bps {spread_bps}"
    bullets = [
        f"1m return {ret_1m}",
        f"volume_per_sec {volume_per_sec}",
    ]
    risks = []
    if features.get("anomaly"):
        risks.append("Anomaly flag raised: return/volume exceeded threshold.")

    return Summary(headline=headline, bullets=bullets, risks=risks)
