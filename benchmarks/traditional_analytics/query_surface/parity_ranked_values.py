# SPDX-License-Identifier: Apache-2.0
"""Deterministic wide Top-K values and Python-only result oracles."""

from __future__ import annotations


ROW_COUNT = 65_536
GROUP_ROWS = 8_192
PAYLOAD_COUNT = 64
_PAYLOAD_MASK = (1 << 48) - 1
_PAYLOAD_SIGN = 1 << 47


def _priority(row_id: int, scattered: bool) -> int:
    if scattered:
        return (row_id % GROUP_ROWS) * 8 + row_id // GROUP_ROWS
    return row_id


def _score(row_id: int, scattered: bool) -> int | None:
    priority = _priority(row_id, scattered)
    if priority >= 128 and priority % 17 == 0:
        return None
    return priority // 2


def _payload(row_id: int, column: int) -> int:
    """Return a deterministic signed value in the 48-bit integer range."""
    mixed = (
        row_id * 0x9E3779B97F4A7
        + (column + 1) * 0xD1B54A32D192ED03
        + (row_id ^ (column * 0x94D049BB133111EB)) * 0x2545F4914F6CDD1D
    ) & _PAYLOAD_MASK
    return mixed - _PAYLOAD_SIGN


def _ordered_rows(scattered: bool, nulls_first: bool = False) -> list[tuple[int, int | None]]:
    logical = [(row_id, _score(row_id, scattered)) for row_id in range(ROW_COUNT)]
    if nulls_first:
        logical.sort(key=lambda row: (row[1] is not None, row[1] or 0, row[0]))
    else:
        logical.sort(key=lambda row: (row[1] is None, row[1] or 0, row[0]))
    return logical


def _case(
    logical: list[tuple[int, int | None]],
    width: int,
    limit: int,
    offset: int,
    nulls: str = "LAST",
    computed: bool = False,
) -> tuple[str, tuple[str, ...], list[tuple[int, ...]]]:
    names = tuple(f"p{column}" for column in range(width))
    key = "score + 1" if computed else "score"
    sql = (
        f"SELECT {', '.join(names)} FROM events "
        f"ORDER BY {key} ASC NULLS {nulls}, row_id ASC "
        f"LIMIT {limit} OFFSET {offset}"
    )
    selected = logical[offset : offset + limit]
    rows = [tuple(_payload(row_id, column) for column in range(width)) for row_id, _ in selected]
    return sql, names, rows


def make_table(scattered: bool):
    """Build 65,536 logical rows in eight groups with 64 signed payloads."""
    import pyarrow as pa

    row_ids = list(range(ROW_COUNT))
    score_values = [_score(row_id, scattered) for row_id in row_ids]
    names = ("row_id", "score", *(f"p{column}" for column in range(PAYLOAD_COUNT)))
    arrays = [
        pa.array(row_ids, type=pa.int64()),
        pa.array(score_values, type=pa.int64()),
    ]
    arrays.extend(
        pa.array([_payload(row_id, column) for row_id in row_ids], type=pa.int64())
        for column in range(PAYLOAD_COUNT)
    )
    schema = pa.schema(
        [
            pa.field("row_id", pa.int64(), nullable=True),
            pa.field("score", pa.int64(), nullable=True),
            *(pa.field(f"p{column}", pa.int64(), nullable=True) for column in range(PAYLOAD_COUNT)),
        ]
    )
    return pa.Table.from_arrays(arrays, schema=schema)


def cases(scattered: bool) -> dict[str, tuple[str, tuple[str, ...], list[tuple[int, ...]]]]:
    """Return SQL, output names, and independently sorted exact result rows."""
    cases = {}
    logical = _ordered_rows(scattered)
    for width in (1, 4, 16, 64):
        for limit in (1, 4, 16, 32):
            for offset in (0, 3):
                name = f"{'scattered' if scattered else 'clustered'}_w{width}_k{limit}_o{offset}"
                cases[name] = _case(logical, width, limit, offset)

    null_first = _ordered_rows(scattered, nulls_first=True)
    cases[f"{'scattered' if scattered else 'clustered'}_nulls_first_w4_k32_o3"] = _case(
        null_first, 4, 32, 3, nulls="FIRST"
    )
    cases[f"{'scattered' if scattered else 'clustered'}_computed_w4_k16_o0"] = _case(
        logical, 4, 16, 0, computed=True
    )
    # A large prefix exceeds the bounded selection threshold.
    cases[f"{'scattered' if scattered else 'clustered'}_dense"] = _case(logical, 1, 17_000, 3)
    return cases
