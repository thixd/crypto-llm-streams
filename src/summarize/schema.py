from __future__ import annotations

from typing import List

from pydantic import BaseModel, Field


class Summary(BaseModel):
    """Structured summary output required from LLM or template."""

    headline: str
    bullets: List[str] = Field(default_factory=list)
    risks: List[str] = Field(default_factory=list)
