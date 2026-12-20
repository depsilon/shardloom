# SPDX-License-Identifier: Apache-2.0
"""Calendar, timestamp and duration expression declarations."""

from __future__ import annotations

import builtins
from datetime import date, datetime

from ._compat import dataclass
from .query import (
    ColumnExpression, MAX_DATE_ARITHMETIC_DAYS, MAX_TIMESTAMP_ARITHMETIC_SECONDS,
    _expression_inputs, _normalize_timestamp_literal, _require_non_empty,
    _sql_computed_projection_expression, _sql_literal,
)

_INTERVAL_SECOND_MULTIPLIERS = {
    "DAY": 86_400,
    "HOUR": 3_600,
    "MINUTE": 60,
    "SECOND": 1,
}


@dataclass(frozen=True, slots=True)
class IntervalLiteral:
    """A scoped ANSI interval literal for admitted temporal helper functions."""

    value: int
    unit: str

    def __post_init__(self) -> None:
        interval_value = _normalize_interval_integer(self.value)
        unit = _normalize_interval_unit(self.unit)
        multiplier = _INTERVAL_SECOND_MULTIPLIERS[unit]
        if builtins.abs(interval_value * multiplier) > MAX_TIMESTAMP_ARITHMETIC_SECONDS:
            raise ValueError(
                "interval literal admits absolute values within the scoped temporal arithmetic bound"
            )
        object.__setattr__(self, "value", interval_value)
        object.__setattr__(self, "unit", unit)

    @property
    def sql(self) -> str:
        """Return the SQL rendering accepted by ShardLoom temporal helpers."""

        return f"INTERVAL '{self.value}' {self.unit}"

    def __str__(self) -> str:
        return self.sql


def _interval_literal(value: object, unit: str) -> IntervalLiteral:
    return IntervalLiteral(_normalize_interval_integer(value), unit)


def _normalize_interval_integer(value: object) -> int:
    if isinstance(value, bool):
        raise ValueError("interval literal value must be a signed integer literal")
    if isinstance(value, int):
        return value
    text = _require_non_empty("interval literal value", value)
    if text in {"+", "-"} or not all(
        ch.isdigit() or (index == 0 and ch in {"+", "-"})
        for index, ch in enumerate(text)
    ):
        raise ValueError("interval literal value must be a signed integer literal")
    return int(text)


def _normalize_interval_unit(value: object) -> str:
    unit = _require_non_empty("interval unit", value).upper()
    aliases = {
        "DAY": "DAY",
        "DAYS": "DAY",
        "HOUR": "HOUR",
        "HOURS": "HOUR",
        "MINUTE": "MINUTE",
        "MINUTES": "MINUTE",
        "SECOND": "SECOND",
        "SECONDS": "SECOND",
    }
    try:
        return aliases[unit]
    except KeyError as exc:
        raise ValueError(
            "interval unit must be one of DAY, HOUR, MINUTE, or SECOND"
        ) from exc


def interval_days(value: object) -> IntervalLiteral:
    """Return a scoped `INTERVAL '<n>' DAY` literal."""

    return _interval_literal(value, "DAY")


def interval_hours(value: object) -> IntervalLiteral:
    """Return a scoped `INTERVAL '<n>' HOUR` literal."""

    return _interval_literal(value, "HOUR")


def interval_minutes(value: object) -> IntervalLiteral:
    """Return a scoped `INTERVAL '<n>' MINUTE` literal."""

    return _interval_literal(value, "MINUTE")


def interval_seconds(value: object) -> IntervalLiteral:
    """Return a scoped `INTERVAL '<n>' SECOND` literal."""

    return _interval_literal(value, "SECOND")


class TemporalExpressions:
    """Calendar, timestamp and duration expression declarations."""

    def date_add_days(self, days: object) -> "ColumnExpression":
        """Return a scoped typed-date day-add expression; native admission checks its domain."""

        normalized_days = _normalize_date_arithmetic_days(days)
        return ColumnExpression(f"DATE_ADD_DAYS({self.sql}, {normalized_days})", *_expression_inputs(self, days))

    def date_sub_days(self, days: object) -> "ColumnExpression":
        """Return a scoped typed-date day-subtract expression; native admission checks its domain."""

        normalized_days = _normalize_date_arithmetic_days(days)
        return ColumnExpression(f"DATE_SUB_DAYS({self.sql}, {normalized_days})", *_expression_inputs(self, days))

    def timestamp_add_seconds(self, seconds: object) -> "ColumnExpression":
        """Return a scoped typed-timestamp second-add expression; native admission checks its domain."""

        normalized_seconds = _normalize_timestamp_arithmetic_seconds(seconds)
        return ColumnExpression(
            f"TIMESTAMP_ADD_SECONDS({self.sql}, {normalized_seconds})", *_expression_inputs(self, seconds),
        )

    def timestamp_sub_seconds(self, seconds: object) -> "ColumnExpression":
        """Return a scoped typed-timestamp second-subtract expression; native admission checks its domain."""

        normalized_seconds = _normalize_timestamp_arithmetic_seconds(seconds)
        return ColumnExpression(
            f"TIMESTAMP_SUB_SECONDS({self.sql}, {normalized_seconds})", *_expression_inputs(self, seconds),
        )

    def date_diff_days(self, other: object) -> "ColumnExpression":
        """Return a scoped typed-date day-difference expression."""

        return ColumnExpression(
            f"DATE_DIFF_DAYS({self.sql}, {_sql_temporal_difference_arg(other, 'date32')})",
            *_expression_inputs(self, other),
        )

    def timestamp_diff_seconds(self, other: object) -> "ColumnExpression":
        """Return a scoped typed-timestamp second-difference expression."""

        return ColumnExpression(
            f"TIMESTAMP_DIFF_SECONDS({self.sql}, {_sql_temporal_difference_arg(other, 'timestamp_micros')})",
            *_expression_inputs(self, other),
        )

    def date_year(self) -> "ColumnExpression":
        """Return a scoped typed-date year-extract expression for predicates."""

        return ColumnExpression(f"DATE_YEAR({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def date_month(self) -> "ColumnExpression":
        """Return a scoped typed-date month-extract expression for predicates."""

        return ColumnExpression(f"DATE_MONTH({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def date_day(self) -> "ColumnExpression":
        """Return a scoped typed-date day-of-month extract expression for predicates."""

        return ColumnExpression(f"DATE_DAY({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_year(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp year-extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_YEAR({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_month(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp month-extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_MONTH({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_day(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp day-of-month extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_DAY({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_hour(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp hour extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_HOUR({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_minute(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp minute extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_MINUTE({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def extract_minute(self) -> "ColumnExpression":
        """Extract a minute from integer epoch seconds or timestamp text.

        TimestampMicros values should use :meth:`timestamp_minute`.
        """

        return ColumnExpression(f"EXTRACT_MINUTE({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def date_trunc_minute(self) -> "ColumnExpression":
        """Truncate integer epoch seconds or timestamp text to the minute."""

        return ColumnExpression(f"DATE_TRUNC_MINUTE({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_second(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp second extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_SECOND({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def temporal_extract(self, part: str) -> "ColumnExpression":
        """Declare extraction of a literal calendar part; native admission validates support."""

        return self._temporal_call("temporal_extract", _temporal_control_literal("part", part))

    def temporal_trunc(self, part: str, *, ambiguity: str = "reject") -> "ColumnExpression":
        """Declare truncation to a calendar part with an explicit ambiguity policy."""

        return self._temporal_call(
            "temporal_trunc", _temporal_control_literal("part", part),
            _temporal_control_literal("ambiguity", ambiguity),
        )

    def temporal_bucket(
        self, every: int, unit: str, *, origin: int | None = None,
        month_end: str = "reject", ambiguity: str = "reject",
    ) -> "ColumnExpression":
        """Declare an anchored bucket; all calendar and tick arithmetic is native.

        Units are s, ms, us, ns, calendar_days or calendar_months. Origin is
        exact source-domain ticks; None uses epoch zero for elapsed grids or
        local 1970-01-01 midnight for calendar grids. Calendar policies reject
        ambiguous times and missing month-end dates unless explicitly changed.
        """

        if isinstance(every, bool) or not isinstance(every, int) or every <= 0:
            raise ValueError("temporal bucket spacing requires a positive integer")
        if origin is not None and (isinstance(origin, bool) or not isinstance(origin, int)):
            raise TypeError("temporal bucket origin requires integer ticks or None")
        return self._temporal_call(
            "temporal_bucket", str(every), _temporal_control_literal("unit", unit),
            "NULL" if origin is None else str(origin),
            _temporal_control_literal("month_end", month_end),
            _temporal_control_literal("ambiguity", ambiguity),
        )

    def calendar_add_days(self, days: object, *, ambiguity: str = "reject") -> "ColumnExpression":
        """Declare local calendar-day arithmetic with explicit ambiguity policy."""

        return self._temporal_call(
            "calendar_add_days", _temporal_value_sql(days),
            _temporal_control_literal("ambiguity", ambiguity), sources=(days,),
        )

    def calendar_add_months(
        self, months: object, *, month_end: str = "reject", ambiguity: str = "reject"
    ) -> "ColumnExpression":
        """Declare calendar-month arithmetic with explicit month-end and ambiguity policies."""

        return self._temporal_call(
            "calendar_add_months", _temporal_value_sql(months),
            _temporal_control_literal("month_end", month_end),
            _temporal_control_literal("ambiguity", ambiguity), sources=(months,),
        )

    def temporal_add_duration(self, other: object) -> "ColumnExpression":
        """Declare typed temporal addition by a fixed duration."""

        return self._temporal_call("temporal_add_duration", _temporal_value_sql(other), sources=(other,))

    def temporal_sub_duration(self, other: object) -> "ColumnExpression":
        """Declare typed temporal subtraction by a fixed duration."""

        return self._temporal_call("temporal_sub_duration", _temporal_value_sql(other), sources=(other,))

    def timestamp_difference(self, other: object) -> "ColumnExpression":
        """Declare a typed difference between timestamps."""

        return self._temporal_call("timestamp_difference", _temporal_value_sql(other), sources=(other,))

    def timestamp_assign_timezone(
        self, timezone: str, *, ambiguity: str = "reject"
    ) -> "ColumnExpression":
        """Declare timezone assignment with explicit ambiguity policy."""

        return self._temporal_call(
            "timestamp_assign_timezone", _temporal_control_literal("timezone", timezone),
            _temporal_control_literal("ambiguity", ambiguity),
        )

    def timestamp_convert_timezone(self, timezone: str) -> "ColumnExpression":
        """Change a zoned instant's presentation zone while preserving its ticks."""

        return self._temporal_call(
            "timestamp_convert_timezone", _temporal_control_literal("timezone", timezone)
        )

    def timestamp_remove_timezone(self) -> "ColumnExpression":
        """Remove a timestamp's zone while preserving its local civil fields."""

        return self._temporal_call("timestamp_remove_timezone")

    def _temporal_call(
        self, name: str, *arguments: str, sources: tuple[object, ...] = ()
    ) -> "ColumnExpression":
        sql = f"{name.upper()}({', '.join((self.sql, *arguments))})"
        values = (self, *sources)
        return ColumnExpression(sql, *_expression_inputs(*values))


def _normalize_date_arithmetic_days(value: object) -> str:
    if isinstance(value, ColumnExpression):
        return _sql_computed_projection_expression(value)
    interval = _coerce_interval_literal(value)
    if interval is not None:
        if interval.unit != "DAY":
            raise ValueError("date arithmetic interval literals admit DAY units only")
        if builtins.abs(interval.value) > MAX_DATE_ARITHMETIC_DAYS:
            raise ValueError("date arithmetic days admits absolute values <= 366000")
        return interval.sql
    if isinstance(value, bool):
        raise ValueError("date arithmetic days must be a signed integer literal")
    if isinstance(value, int):
        days = value
    else:
        text = _require_non_empty("date arithmetic days", value)
        if text in {"+", "-"} or not all(
            ch.isdigit() or (index == 0 and ch in {"+", "-"})
            for index, ch in enumerate(text)
        ):
            raise ValueError("date arithmetic days must be a signed integer literal")
        days = int(text)
    if not -(1 << 63) <= days < (1 << 64):
        raise ValueError("date arithmetic days must fit int64 or uint64")
    return str(days)


def _normalize_timestamp_arithmetic_seconds(value: object) -> str:
    if isinstance(value, ColumnExpression):
        return _sql_computed_projection_expression(value)
    interval = _coerce_interval_literal(value)
    if interval is not None:
        seconds = interval.value * _INTERVAL_SECOND_MULTIPLIERS[interval.unit]
        if builtins.abs(seconds) > MAX_TIMESTAMP_ARITHMETIC_SECONDS:
            raise ValueError(
                "timestamp arithmetic seconds admits absolute values <= 31622400000"
            )
        return interval.sql
    if isinstance(value, bool):
        raise ValueError("timestamp arithmetic seconds must be a signed integer literal")
    if isinstance(value, int):
        seconds = value
    else:
        text = _require_non_empty("timestamp arithmetic seconds", value)
        if text in {"+", "-"} or not all(
            ch.isdigit() or (index == 0 and ch in {"+", "-"})
            for index, ch in enumerate(text)
        ):
            raise ValueError(
                "timestamp arithmetic seconds must be a signed integer literal"
            )
        seconds = int(text)
    if not -(1 << 63) <= seconds < (1 << 64):
        raise ValueError("timestamp arithmetic seconds must fit int64 or uint64")
    return str(seconds)


def _coerce_interval_literal(value: object) -> IntervalLiteral | None:
    if isinstance(value, IntervalLiteral):
        return value
    if isinstance(value, str):
        return _parse_interval_literal_sql(value)
    return None


def _parse_interval_literal_sql(value: str) -> IntervalLiteral | None:
    text = value.strip()
    lowered = text.lower()
    if not lowered.startswith("interval"):
        return None
    if len(text) > len("interval") and not text[len("interval")].isspace():
        return None
    parts = text.split(maxsplit=2)
    if len(parts) != 3 or parts[0].lower() != "interval":
        raise ValueError(
            "interval SQL literals must use INTERVAL '<signed integer>' DAY|HOUR|MINUTE|SECOND"
        )
    literal = parts[1]
    if len(literal) < 3 or not literal.startswith("'") or not literal.endswith("'"):
        raise ValueError("interval SQL literal value must be single quoted")
    unit = _normalize_interval_unit(parts[2])
    return _interval_literal(literal[1:-1], unit)


def _sql_temporal_difference_arg(value: object, dtype: str) -> str:
    if isinstance(value, ColumnExpression):
        return value.sql
    if dtype == "date32":
        if isinstance(value, datetime):
            raise TypeError("date_diff_days arguments must be date values or columns")
        if isinstance(value, date):
            return f"DATE '{value.isoformat()}'"
    elif dtype == "timestamp_micros":
        if isinstance(value, datetime):
            return f"TIMESTAMP '{_normalize_timestamp_literal(value)}'"
    else:
        raise ValueError("temporal difference dtype must be date32 or timestamp_micros")
    raise TypeError("temporal difference arguments must be shardloom columns or typed literals")


def _temporal_control_literal(name: str, value: object) -> str:
    if not isinstance(value, str):
        raise TypeError(f"temporal {name} must be a string literal")
    return _sql_literal(value)


def _temporal_value_sql(value: object) -> str:
    if isinstance(value, ColumnExpression):
        if not value.sql.strip():
            raise ValueError("temporal expression must not be empty")
        return value.sql
    return _sql_literal(value)
