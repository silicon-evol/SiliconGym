"""Instance-declared score bounds; legacy instances remain normalized [0, 1].

This module validates numbers, never computes rewards. A Task evaluator owns
the formula. A frozen Workspace owns the allowed range for its executions.
"""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import math
from typing import Any, Mapping

DEFAULT_RANGE = {"minimum": 0, "maximum": 1}


def bounds(document: Mapping[str, Any]) -> dict[str, float]:
    value = document.get("score_range", DEFAULT_RANGE)
    if (not isinstance(value, dict) or set(value) != {"minimum", "maximum"}
            or any(type(x) not in (int, float) or not math.isfinite(x) for x in value.values())
            or value["minimum"] != 0 or value["maximum"] <= 0):
        raise ValueError("score_range requires minimum=0 and a finite positive maximum")
    return dict(value)


def fields(document: Mapping[str, Any]) -> dict[str, Any]:
    return {"score_range": bounds(document)} if "score_range" in document else {}


def validate(score: Any, document: Mapping[str, Any]) -> None:
    limits = bounds(document)
    if (type(score) not in (int, float) or not math.isfinite(score)
            or not limits["minimum"] <= score <= limits["maximum"]):
        raise ValueError(f"Feedback score must be finite and in [{limits['minimum']}, {limits['maximum']}]")


def validate_tree(value: Any, inherited: Mapping[str, Any] | None = None) -> None:
    """Batch items carry their own bounds; nested summaries inherit them."""
    if isinstance(value, dict):
        policy = {"score_range": bounds(value)} if "score_range" in value else (inherited or {})
        if "score" in value and value["score"] is not None:
            validate(value["score"], policy)
        for child in value.values():
            validate_tree(child, policy)
    elif isinstance(value, list):
        for child in value:
            validate_tree(child, inherited)
