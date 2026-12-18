# SPDX-License-Identifier: Apache-2.0
"""Declare and validate sampling options for all native entry points."""

from __future__ import annotations

import math

from . import query as q


def sample(
    source_frame: q.LazyFrame, /,
    n: int | None = None,
    fraction: float | None = None,
    seed: int | None = None,
    *,
    frac: float | None = None,
    random_state: int | None = None,
    weights: object | None = None,
    replace: bool = False,
    check: bool = False,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    effective_fraction = _normalize_sample_fraction_alias(
        fraction=fraction,
        frac=frac,
    )
    effective_seed = _normalize_sample_seed_alias(
        seed=seed,
        random_state=random_state,
    )
    target_ref = _normalize_sample_target(
        n=n,
        fraction=effective_fraction,
        seed=effective_seed,
        weights=weights,
        replace=replace,
    )
    if effective_seed is not None and (
        isinstance(effective_seed, bool) or not isinstance(effective_seed, int)
    ):
        return source_frame._unsupported_operation("sample", target_ref, check=check)
    sample_weight_column = _normalize_sample_weight_column(weights)
    if weights is not None and sample_weight_column is None:
        return source_frame._unsupported_operation("sample", target_ref, check=check)
    sample_seed = (
        0
        if effective_seed is None
        else q._normalize_non_negative_int("sample seed", effective_seed)
    )
    if effective_fraction is not None:
        sample_fraction = _normalize_sample_fraction_value(effective_fraction)
        values = ["fraction", f"{sample_fraction:.12g}", str(sample_seed)]
        if sample_weight_column is not None:
            values = [
                f"fraction={sample_fraction:.12g}",
                f"seed={sample_seed}",
                f"weights={sample_weight_column}",
            ]
        if replace is True:
            values.append("replacement")
        return source_frame._append(
            q.WorkflowOperation(
                "sample",
                tuple(values),
            )
        )
    sample_n = 1 if n is None else q._normalize_non_negative_int("sample n", n)
    q._validate_positive_row_count("sample n", sample_n)
    if sample_weight_column is not None:
        values = [f"n={sample_n}", f"seed={sample_seed}", f"weights={sample_weight_column}"]
        if replace is True:
            values.append("replacement")
        return source_frame._append(q.WorkflowOperation("sample", tuple(values)))
    if replace is True:
        return source_frame._append(
            q.WorkflowOperation("sample", (str(sample_n), str(sample_seed), "replacement"))
        )
    return source_frame._append(q.WorkflowOperation("sample", (str(sample_n), str(sample_seed))))


def _normalize_sample_target(
    *,
    n: int | None,
    fraction: float | None,
    seed: int | None,
    weights: object | None = None,
    replace: bool = False,
) -> str:
    if n is not None and fraction is not None:
        raise ValueError("sample accepts either n or fraction, not both")
    if not isinstance(replace, bool):
        raise TypeError("sample replace must be boolean")
    parts: list[str] = []
    if fraction is None:
        sample_n = 1 if n is None else q._normalize_non_negative_int("sample n", n)
        parts.append(f"n={sample_n}")
    else:
        if isinstance(fraction, bool) or not isinstance(fraction, (int, float)):
            raise TypeError("sample fraction must be numeric")
        fraction_value = float(fraction)
        if not math.isfinite(fraction_value) or fraction_value <= 0:
            raise ValueError("sample fraction must be positive and finite")
        parts.append(f"fraction={fraction_value:.12g}")
    if seed is not None:
        if isinstance(seed, bool) or not isinstance(seed, int):
            parts.append(f"seed={q._stable_target_value(seed)}")
        else:
            parts.append(f"seed={q._normalize_non_negative_int('sample seed', seed)}")
    if weights is not None:
        parts.append(f"weights={q._stable_target_value(weights)}")
    if replace:
        parts.append("replace=true")
    return ",".join(parts)


def _normalize_sample_fraction_alias(
    *,
    fraction: float | None,
    frac: float | None,
) -> float | None:
    if fraction is not None and frac is not None:
        raise ValueError("sample accepts either fraction or frac, not both")
    return fraction if fraction is not None else frac


def _normalize_sample_fraction_value(fraction: float) -> float:
    if isinstance(fraction, bool) or not isinstance(fraction, (int, float)):
        raise TypeError("sample fraction must be numeric")
    value = float(fraction)
    if not math.isfinite(value) or value <= 0 or value > 1:
        raise ValueError("sample fraction must be finite and in the range (0, 1]")
    return value


def _normalize_sample_weight_column(weights: object | None) -> str | None:
    if weights is None:
        return None
    if not isinstance(weights, str):
        return None
    column = weights.strip()
    if not q._is_sql_identifier(column):
        return None
    return column


def _sample_operation_parts(
    values: tuple[str, ...],
) -> tuple[int | None, float | None, int, bool, str | None] | None:
    """One declaration parser for standalone and composed native sampling."""
    sample_count = None
    sample_fraction = None
    sample_seed = 0
    sample_with_replacement = False
    sample_weight_column = None
    try:
        if any("=" in value for value in values):
            parsed_sample: int | None = None
            parsed_fraction: float | None = None
            parsed_seed = 0
            parsed_replacement = False
            parsed_weight_column: str | None = None
            for value in values:
                if value in {"replacement", "replace=true"}:
                    if parsed_replacement:
                        return None
                    parsed_replacement = True
                elif value.startswith("n="):
                    if parsed_sample is not None:
                        return None
                    parsed_sample = int(value.removeprefix("n="))
                elif value.startswith("fraction=") or value.startswith("frac="):
                    if parsed_fraction is not None:
                        return None
                    _, raw_fraction = value.split("=", 1)
                    parsed_fraction = float(raw_fraction)
                elif value.startswith("seed=") or value.startswith("random_state="):
                    _, raw_seed = value.split("=", 1)
                    parsed_seed = int(raw_seed)
                elif value.startswith("weights=") or value.startswith("weight="):
                    if parsed_weight_column is not None:
                        return None
                    _, raw_weight_column = value.split("=", 1)
                    if not q._is_sql_identifier(raw_weight_column):
                        return None
                    parsed_weight_column = raw_weight_column
                else:
                    return None
            if (parsed_sample is None) == (parsed_fraction is None):
                return None
            if parsed_sample is not None and parsed_sample <= 0:
                return None
            if parsed_fraction is not None and (
                not math.isfinite(parsed_fraction)
                or parsed_fraction <= 0
                or parsed_fraction > 1
            ):
                return None
            if parsed_seed < 0:
                return None
            sample_count = parsed_sample
            sample_fraction = parsed_fraction
            sample_seed = parsed_seed
            sample_with_replacement = parsed_replacement
            sample_weight_column = parsed_weight_column
        elif values and values[0] == "fraction":
            if len(values) < 2:
                return None
            parsed_fraction = float(values[1])
            parsed_seed = int(values[2]) if len(values) > 2 else 0
            parsed_replacement = (
                len(values) > 3 and values[3] == "replacement"
            )
            if len(values) > (4 if parsed_replacement else 3):
                return None
            if (
                not math.isfinite(parsed_fraction)
                or parsed_fraction <= 0
                or parsed_fraction > 1
                or parsed_seed < 0
            ):
                return None
            sample_fraction = parsed_fraction
            sample_seed = parsed_seed
            sample_with_replacement = parsed_replacement
        else:
            parsed_sample = int(values[0])
            parsed_seed = int(values[1]) if len(values) > 1 else 0
            parsed_replacement = len(values) > 2 and values[2] == "replacement"
            if len(values) > (3 if parsed_replacement else 2):
                return None
            if parsed_sample <= 0 or parsed_seed < 0:
                return None
            sample_count = parsed_sample
            sample_seed = parsed_seed
            sample_with_replacement = parsed_replacement
    except (ValueError, TypeError, IndexError):
        return None
    return sample_count, sample_fraction, sample_seed, sample_with_replacement, sample_weight_column


def _normalize_sample_seed_alias(
    *,
    seed: int | None,
    random_state: int | None,
) -> int | None:
    if seed is None:
        return random_state
    if random_state is None:
        return seed
    normalized_seed = q._normalize_non_negative_int("sample seed", seed)
    normalized_random_state = q._normalize_non_negative_int(
        "sample random_state",
        random_state,
    )
    if normalized_seed != normalized_random_state:
        raise ValueError("sample seed and random_state must match when both are provided")
    return normalized_seed
