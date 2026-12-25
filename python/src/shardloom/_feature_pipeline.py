# SPDX-License-Identifier: Apache-2.0
"""Native training reductions and typed vocabulary joins for fitted features."""

from __future__ import annotations

from collections.abc import Mapping
from decimal import Decimal
import json
import math
import os
from pathlib import Path
import re
import struct
import sys
from types import MappingProxyType
from typing import Any

from ._ai_contract import AIWorkflowBoundaryError, _atomic_write_json, _validate_identifier
from ._compat import dataclass

FITTED_PIPELINE_SCHEMA_VERSION = "shardloom.ai_fitted_feature_pipeline.v2"
_ALGORITHM = "shardloom.feature_prep.v2"
_INT = frozenset(f"{prefix}int{width}" for prefix in ("", "u") for width in (8, 16, 32, 64))
_FLOAT = frozenset({"float16", "float32", "float64"})
_DECIMAL = re.compile(r"decimal128\(([1-9][0-9]?),(0|[1-9][0-9]?)\)")


def _failure(message: str, code: str = "SL_AI_INVALID_FEATURE_SPEC") -> AIWorkflowBoundaryError:
    return AIWorkflowBoundaryError(code, message)


def _corrupt(message: str) -> AIWorkflowBoundaryError:
    return _failure(message, "SL_AI_CORRUPT_PIPELINE")


def _number(value: object) -> bool:
    return type(value) in (int, float) and abs(value) <= sys.float_info.max


def _numeric(label: str) -> bool:
    if label in _INT or label in _FLOAT:
        return True
    decimal = _DECIMAL.fullmatch(label)
    return bool(decimal and int(decimal[2]) <= int(decimal[1]) <= 38)


@dataclass(frozen=True, slots=True)
class FeaturePipelineSpec:
    """Declared numeric & categorical feature preparation contract."""

    numeric_columns: tuple[str, ...] = ()
    categorical_columns: tuple[str, ...] = ()
    impute_strategy: str = "mean"
    impute_constant: float = 0.0
    scale_strategy: str = "standard"
    unknown_category_id: int = 0
    null_category_id: int = -1
    algorithm_version: str = _ALGORITHM

    def __post_init__(self) -> None:
        for field in ("numeric_columns", "categorical_columns"):
            columns = getattr(self, field)
            if not isinstance(columns, (tuple, list)):
                raise _failure(f"{field} must be an ordered sequence of column names")
            for name in columns:
                _validate_identifier(name, "feature column")
            object.__setattr__(self, field, tuple(columns))
        if not self.feature_order or len(set(self.feature_order)) != len(self.feature_order):
            raise _failure("feature columns must be nonempty and unique across roles")
        if self.impute_strategy not in ("mean", "median", "constant"):
            raise _failure("unknown imputation strategy", "SL_AI_INVALID_IMPUTE")
        if self.scale_strategy not in ("standard", "minmax", "none"):
            raise _failure("unknown scaling strategy", "SL_AI_INVALID_SCALE")
        if not _number(self.impute_constant):
            raise _failure("impute_constant must be finite", "SL_AI_INVALID_IMPUTE")
        object.__setattr__(self, "impute_constant", float(self.impute_constant))
        ids = (self.unknown_category_id, self.null_category_id)
        if not all(type(x) is int and -(1 << 63) <= x < 1 << 63 for x in ids) or ids[0] == ids[1]:
            raise _failure("unknown and null category IDs must be different Int64 values")
        if self.algorithm_version != _ALGORITHM:
            raise _failure("unsupported feature algorithm version")

    @property
    def feature_order(self) -> tuple[str, ...]:
        return (*self.numeric_columns, *self.categorical_columns)


def _schema(ctx, frame, spec):
    if frame.client is not ctx.client:
        raise _failure("the input must belong to the supplied context")
    fields = dict(frame.schema())
    for name in spec.feature_order:
        if name not in fields:
            raise _failure(f"missing feature column {name!r}", "SL_AI_FEATURE_SCHEMA")
        dtype = fields[name]
        if _numeric(dtype.label):
            continue
        if name in spec.categorical_columns and dtype.name in ("utf8", "binary", "bool"):
            continue
        raise _failure(f"unsupported {dtype.label} feature {name!r}", "SL_AI_FEATURE_SCHEMA")
    return fields


def _feature_schema(fields, spec):
    return tuple((name, fields[name].label) for name in spec.feature_order)


def _training_summary(train_frame, fields, spec):
    """Bind only needed measures. The native reducer owns every per-row update."""
    from . import functions as f
    from .query import col

    columns = []
    measures = {"population": f.count()}
    for i, name in enumerate(spec.numeric_columns):
        key = f"n{i}"
        # Keep integer coefficients intact through the exact average, median
        # and centered moments. Decimal features have a Float64 model domain.
        dtype = fields[name].name
        value = col(name) if dtype in _INT or dtype in _FLOAT else f.cast(name, "float64")
        if train_frame.client.float_policy == "extended" and dtype in _FLOAT:
            # Preserve the count of observed values, but keep NaN and infinity
            # out of ordered and statistical states even for extended sessions.
            raw = key + "_source"
            columns.append(col(name).alias(raw))
            measures[raw] = f.count(raw)
            value = f.case_when(f.is_finite(name), value, None)
        columns.append(value.alias(key))
        measures[key + "_count"] = f.count(key)
        if spec.impute_strategy == "mean" or spec.scale_strategy == "standard":
            measures[key + "_mean"] = f.avg_exact(key)
        if spec.impute_strategy == "median":
            measures[key + "_median"] = f.median(key)
        if spec.scale_strategy == "standard":
            measures[key + "_std"] = f.stddev_pop(key)
        elif spec.scale_strategy == "minmax":
            measures[key + "_min"] = f.min(key)
            measures[key + "_max"] = f.max(key)
    for i, name in enumerate(spec.categorical_columns):
        key = f"c{i}"
        columns.append(col(name).alias(key))
        measures[key] = f.collect_set(key)
    reduced = train_frame.select(*columns).agg(**measures).collect(check=True)
    return reduced.to_arrow()


def _stats(summary, i, spec):
    key = f"n{i}_"

    def value(field):
        return summary.column(key + field)[0].as_py()

    total = summary.column("population")[0].as_py()
    n = value("count")
    if key + "source" in summary.column_names and value("source") != n:
        raise _failure("a training value is non-finite", "SL_AI_NONFINITE_FEATURE")
    center, scale = 0.0, 1.0
    fill = spec.impute_constant
    if n and spec.impute_strategy != "constant":
        fill = value(spec.impute_strategy)
    if spec.scale_strategy == "standard" and n:
        # Merge the observed population with a zero-variance population
        # of missing rows. Work stays constant regardless of row count.
        mean, deviation = value("mean"), value("std")
        observed, missing = n / total, (total - n) / total
        delta = fill - mean
        center, scale = mean, deviation
        if missing:
            weight = math.sqrt(observed * missing)
            if math.isfinite(delta):
                center = mean + delta * missing
                between = delta * weight
            else:
                # Two finite values of opposite sign can have an infinite
                # difference. Weight each first so the result stays in range.
                center = mean * observed + fill * missing
                between = fill * weight - mean * weight
            scale = math.hypot(deviation * math.sqrt(observed), between)
    elif spec.scale_strategy == "minmax" and n:
        lo, hi = value("min"), value("max")
        if n < total:
            lo, hi = min(lo, fill), max(hi, fill)
        center, scale = float(lo), float(hi - lo)
    elif not n and spec.scale_strategy != "none":
        center = fill
    if not all(_number(v) for v in (fill, center, scale)):
        raise _failure("training produced non-finite statistics", "SL_AI_NONFINITE_FEATURE")
    return {"impute_value": fill, "center": center, "scale": scale or 1.0}


def _encode(value, label):
    if label == "utf8":
        return value
    if label == "binary":
        return value.hex()
    if label in _FLOAT:
        if not math.isfinite(value):
            raise _failure("a category is non-finite", "SL_AI_NONFINITE_FEATURE")
        if value == 0:
            return "0.0"
    if label.startswith("decimal128(") and value.is_zero():
        value = value.copy_abs()
    return str(value)


def _decode(key, label):
    if label == "utf8":
        return key
    if label == "binary":
        return bytes.fromhex(key)
    if label == "bool":
        return {"True": True, "False": False}[key]
    if label in _INT:
        return int(key)
    if label in _FLOAT:
        return float(key)
    return Decimal(key)


def _vocabulary(column, label):
    item = column[0]
    if not item.is_valid:
        return {}
    return {_encode(key, label): i for i, key in enumerate(item.as_py(), 1)}


def _representable(value, label):
    """Verify that restoring typed lookup keys cannot narrow or alias a value."""
    if label in _INT:
        bits = int(label.split("int")[1])
        start = 0 if label.startswith("u") else -(1 << (bits - 1))
        return start <= value < start + (1 << bits)
    if label in _FLOAT:
        if not math.isfinite(value):
            return False
        if label != "float64":
            fmt = "e" if label == "float16" else "f"
            return struct.unpack(fmt, struct.pack(fmt, value))[0] == value
    if label == "utf8":
        value.encode("utf-8")
    decimal = _DECIMAL.fullmatch(label)
    if decimal:
        parts = value.as_tuple()
        return (value.is_finite() and parts.exponent == -int(decimal[2])
                and len(parts.digits) <= int(decimal[1]))
    return True


def _check_labels(raw, dtype, spec):
    """Restore the original typed keys and reject lossy or repeated identities."""
    if not isinstance(raw, Mapping):
        raise _corrupt("expected a vocabulary for every categorical column")
    if any(1 <= special <= len(raw) for special in (spec.null_category_id, spec.unknown_category_id)):
        raise _corrupt("reserved category IDs overlap the learned vocabulary")
    previous = None
    vocabulary = {}
    for expected, (key, position) in enumerate(raw.items(), 1):
        if not isinstance(key, str) or type(position) is not int or position != expected:
            raise _corrupt("category IDs must be unique and contiguous in native key order")
        try:
            value = _decode(key, dtype)
            if (not _representable(value, dtype) or _encode(value, dtype) != key
                    or (previous is not None and value <= previous)):
                raise _corrupt("invalid category identity or order")
        except (ArithmeticError, ValueError, KeyError, TypeError, struct.error) as exc:
            raise _corrupt("category is incompatible with its training type") from exc
        vocabulary[key] = position
        previous = value
    return MappingProxyType(vocabulary)


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise _corrupt("duplicate JSON field in fitted feature state")
        result[key] = value
    return result


def _apply_category(ctx, frame, fields, name, vocabulary, spec):
    """One native many-to-one left join per vocabulary, independent of its size."""
    from . import functions as f
    from .query import col

    def mapped(label):
        return f.case_when(col(label).is_null(), spec.null_category_id, spec.unknown_category_id)

    if not vocabulary:
        return frame.with_column(name, mapped(name))
    import pyarrow as pa
    from ._result_values import _arrow_type

    label = fields[name].label
    key = pa.array((_decode(value, label) for value in vocabulary), type=_arrow_type(fields[name], pa))
    code = "category_id" if name != "category_id" else "category_position"
    right = ctx.from_arrow_table(pa.table({name: key, code: pa.array(vocabulary.values(), type=pa.int64())}))
    value = f.case_when(
        col(f"f.{name}").is_null(), spec.null_category_id,
        f.coalesce(col(f"d.{code}"), f.lit(spec.unknown_category_id)),
    )
    joined = frame.join(right, on=name, how="left")
    return joined.select(*[
        (value if field == name else col(f"f.{field}")).alias(field) for field in fields
    ])


@dataclass(frozen=True, slots=True)
class FittedFeaturePipeline:
    """Immutable fitted feature state saved/reopened across training and inference."""

    schema_version: str
    algorithm_version: str
    spec: FeaturePipelineSpec
    feature_order: tuple[str, ...]
    input_schema: tuple[tuple[str, str], ...]
    numeric_params: Mapping[str, Mapping[str, float]]
    category_vocabularies: Mapping[str, Mapping[str, int]]

    def __post_init__(self) -> None:
        spec = self.spec
        if not isinstance(spec, FeaturePipelineSpec):
            raise _corrupt("expected a feature pipeline specification")
        if self.schema_version != FITTED_PIPELINE_SCHEMA_VERSION or self.algorithm_version != spec.algorithm_version:
            raise _corrupt("unexpected fitted pipeline schema or algorithm version")
        if (not isinstance(self.input_schema, tuple)
                or any(not isinstance(pair, tuple) or len(pair) != 2 for pair in self.input_schema)
                or self.feature_order != spec.feature_order
                or tuple(name for name, _ in self.input_schema) != self.feature_order):
            raise _corrupt("feature order disagrees with the declared schema")
        if not isinstance(self.numeric_params, Mapping) or set(self.numeric_params) != set(spec.numeric_columns):
            raise _corrupt("numeric parameters do not cover the declared features")
        if not isinstance(self.category_vocabularies, Mapping) or set(self.category_vocabularies) != set(spec.categorical_columns):
            raise _corrupt("category vocabularies do not cover the declared features")
        params, vocabularies = {}, {}
        for name, label in self.input_schema:
            if not isinstance(label, str):
                raise _corrupt("invalid fitted input type")
            if name in self.numeric_params:
                items = self.numeric_params[name]
                if (not _numeric(label) or not isinstance(items, Mapping)
                        or set(items) != {"impute_value", "center", "scale"}
                        or not all(_number(v) for v in items.values()) or items["scale"] <= 0):
                    raise _corrupt("expected finite numeric parameters and a positive scale")
                params[name] = MappingProxyType({k: float(v) for k, v in items.items()})
            else:
                if not _numeric(label) and label not in ("utf8", "binary", "bool"):
                    raise _corrupt("invalid fitted category type")
                vocabularies[name] = _check_labels(self.category_vocabularies[name], label, spec)
        object.__setattr__(self, "numeric_params", MappingProxyType(params))
        object.__setattr__(self, "category_vocabularies", MappingProxyType(vocabularies))

    @classmethod
    def fit(cls, ctx: Any, train_frame: Any, spec: FeaturePipelineSpec) -> FittedFeaturePipeline:
        """Reduce a declared training population once, including exact vocabularies."""
        fields = _schema(ctx, train_frame, spec)
        summary = _training_summary(train_frame, fields, spec)
        return cls(
            schema_version=FITTED_PIPELINE_SCHEMA_VERSION,
            algorithm_version=spec.algorithm_version,
            spec=spec,
            feature_order=spec.feature_order,
            input_schema=_feature_schema(fields, spec),
            numeric_params={name: _stats(summary, i, spec) for i, name in enumerate(spec.numeric_columns)},
            category_vocabularies={
                name: _vocabulary(summary.column(f"c{i}"), fields[name].label)
                for i, name in enumerate(spec.categorical_columns)
            },
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "algorithm_version": self.algorithm_version,
            "spec": {
                "numeric_columns": list(self.spec.numeric_columns),
                "categorical_columns": list(self.spec.categorical_columns),
                "impute_strategy": self.spec.impute_strategy,
                "impute_constant": self.spec.impute_constant,
                "scale_strategy": self.spec.scale_strategy,
                "unknown_category_id": self.spec.unknown_category_id,
                "null_category_id": self.spec.null_category_id,
                "algorithm_version": self.spec.algorithm_version,
            },
            "feature_order": list(self.feature_order),
            "input_schema": [
                {"name": name, "type": dtype} for name, dtype in self.input_schema
            ],
            "numeric_params": {k: dict(v) for k, v in self.numeric_params.items()},
            "category_vocabularies": {k: dict(v) for k, v in self.category_vocabularies.items()},
        }

    def save(self, path: str | os.PathLike[str]) -> Path:
        target = Path(path)
        _atomic_write_json(target, self.to_dict())
        return target

    @classmethod
    def load(cls, path: str | os.PathLike[str]) -> FittedFeaturePipeline:
        """Check the exact saved contract before any parameter can enter a request."""
        try:
            payload = json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
            if set(payload) != {"schema_version", "algorithm_version", "spec", "feature_order",
                                "input_schema", "numeric_params", "category_vocabularies"}:
                raise _corrupt("fitted pipeline fields do not match the schema")
            if payload["schema_version"] != FITTED_PIPELINE_SCHEMA_VERSION:
                raise _corrupt("unexpected fitted pipeline schema version")
            from dataclasses import fields
            raw = payload["spec"]
            if set(raw) != {field.name for field in fields(FeaturePipelineSpec)}:
                raise _corrupt("invalid fitted specification")
            spec = FeaturePipelineSpec(**raw)
            if not isinstance(payload["feature_order"], list) or not isinstance(payload["input_schema"], list):
                raise _corrupt("ordered feature and schema lists are required")
            if any(set(item) != {"name", "type"} for item in payload["input_schema"]):
                raise _corrupt("invalid fitted input schema")
            # JSON object field order is insignificant. Restore by the saved
            # ordinal, then check each key against that exact ordinal and dtype.
            vocabs = {
                name: dict(sorted(items.items(), key=lambda item: item[1]))
                for name, items in payload["category_vocabularies"].items()
            }
            return cls(
                schema_version=payload["schema_version"],
                algorithm_version=payload["algorithm_version"],
                spec=spec,
                feature_order=tuple(payload["feature_order"]),
                input_schema=tuple((item["name"], item["type"]) for item in payload["input_schema"]),
                numeric_params=payload["numeric_params"],
                category_vocabularies=vocabs,
            )
        except AIWorkflowBoundaryError as exc:
            if exc.code == "SL_AI_CORRUPT_PIPELINE":
                raise
            raise _corrupt("invalid saved feature specification") from exc
        except (TypeError, ValueError, AttributeError, KeyError, ArithmeticError, RecursionError) as exc:
            raise _corrupt("invalid fitted feature state") from exc

    def transform(self, ctx: Any, frame: Any) -> Any:
        """Declare training-time scaling and typed, order-preserving lookups."""
        from . import functions as f
        from .query import col

        fields = _schema(ctx, frame, self.spec)
        if _feature_schema(fields, self.spec) != self.input_schema:
            raise _failure("inference column types differ from training", "SL_AI_FEATURE_SCHEMA")
        for name, vocab in self.category_vocabularies.items():
            frame = _apply_category(ctx, frame, fields, name, vocab, self.spec)
        if not self.numeric_params:
            return frame

        def transform_one(name):
            if name not in self.numeric_params:
                return col(name)
            params = self.numeric_params[name]
            filled = f.coalesce(f.cast(name, "float64"), f.lit(params["impute_value"]))
            if self.spec.scale_strategy != "none":
                center, scale = params["center"], params["scale"]
                # A large centered difference can overflow before division.
                # Halving by a power of two leaves the normal quotient intact.
                if scale >= 2. and abs(center) >= math.ulp(sys.float_info.max) / 2:
                    filled, center, scale = filled * .5, center * .5, scale * .5
                filled = (filled - center) / scale
            return filled.alias(name)

        return frame.select(*(transform_one(name) for name in fields))
