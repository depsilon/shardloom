"""Independent generated writer controls. No timing or scored-data access."""

import gc
import hashlib
import json
import sys
from decimal import Decimal
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
import shardloom as sl
from shardloom import _native as native


def pin(table):
    stream = pa.BufferOutputStream()
    with pa.ipc.new_stream(stream, table.schema) as out:
        out.write_table(table.combine_chunks(), max_chunksize=2048)
    return hashlib.sha256(stream.getvalue()).hexdigest()


def generated(mode, n):
    rng = Random(243)
    for k in range(n):
        value = (k * 104729 % 2777777311) - 1140298999
        if mode == "low" or mode == "late_low" and k >= 2048:
            value = k % 11
        if mode == "late_high" and k < 2048:
            value = k % 11
        if mode == "entropy":
            value = rng.randrange(-(10**17), 10**17)
        if mode == "sparse" and k % 10 != 8:
            yield None
        elif k % 23 == 0:
            yield None
        else:
            yield Decimal(value).scaleb(-2)


def main(label):
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    assert label in ("parent", "candidate")
    print("binding", hashlib.sha256(Path(native.__file__).read_bytes()).hexdigest(), flush=True)
    for mode in ("diverse", "low", "sparse", "entropy", "late_low", "late_high"):
        n = 65537
        dtype = pa.decimal128(18 if mode == "entropy" else 15, 2)
        cost = list(generated(mode, n))
        amounts = [Decimal(i % 11).scaleb(-2) for i in range(n)]
        data = pa.table(
            {
                "cost": pa.array(cost, type=dtype),
                "discount": pa.array(amounts, type=pa.decimal128(15, 2)),
            }
        )
        with (
            TemporaryDirectory(prefix="writer-check-") as staging,
            sl.context(
                transport="native",
                memory_bytes=64 << 20,
                max_parallelism=2,
            ) as ctx,
        ):
            folder = Path(staging)
            source = folder / "fixture.arrow"
            with pa.ipc.new_file(str(source), data.schema) as out:
                out.write_table(data, max_chunksize=2048)
            path = folder / "result.parquet"
            report = ctx.read_arrow_ipc(source).write_parquet(path, check=True)
            independent = pq.ParquetFile(path)
            assert independent.schema_arrow == data.schema
            assert independent.read() == data
            assert independent.metadata.num_rows == n
            rows = [
                independent.metadata.row_group(i).num_rows
                for i in range(independent.num_row_groups)
            ]
            assert sum(rows) == n and len(rows) >= 2 and all(0 < r <= 65536 for r in rows)
            encodings = []
            for i in range(independent.num_row_groups):
                leaves = independent.metadata.row_group(i)
                assert leaves.num_columns == 2 and all(
                    leaves.column(j).physical_type == "INT64" for j in range(2)
                )
                assert all(leaves.column(j).compression == "SNAPPY" for j in range(2))
                codes = leaves.column(0).encodings
                uses_split = "BYTE_STREAM_SPLIT" in codes
                assert uses_split == (label != "parent" and mode in ("diverse", "late_low")), (
                    mode,
                    i,
                    codes,
                )
                assert "BYTE_STREAM_SPLIT" not in leaves.column(1).encodings, (
                    mode,
                    i,
                    leaves.column(1).encodings,
                )
                assert "RLE_DICTIONARY" in leaves.column(1).encodings
                encodings.append(codes)
            frame = ctx.read_parquet(path)
            read = frame.collect(check=True)
            assert read.to_arrow() == data
            reports = [report, read]
            answers = []
            for pred in ("", " WHERE discount >= 0.07"):
                result = ctx.sql(
                    "SELECT SUM(cost) AS total, COUNT(cost) AS n FROM data" + pred,
                    relations={"data": frame},
                ).collect(check=True, reuse=False)
                reports.append(result)
                actual = result.to_arrow().to_pylist()
                subset = [
                    v for i, v in enumerate(cost) if v is not None and (not pred or i % 11 >= 7)
                ]
                assert actual == [{"total": sum(subset) if subset else None, "n": len(subset)}], (
                    actual,
                    mode,
                    pred,
                )
                answers += actual
            for result in reports:
                fields = result.envelope.field_map
                assert (
                    not result.fallback_attempted
                    and fields.get("external_engine_invoked") == "false"
                )
                assert int(fields["execution_resource_admitted_memory_bytes"]) == 64 << 20
            peaks = [
                int(
                    result.envelope.field_map[
                        "execution_resource_observed_native_peak_reserved_bytes"
                    ]
                )
                for result in reports
            ]
            assert len(peaks) == 4 and all(0 < peak <= 64 << 20 for peak in peaks)
            print(
                json.dumps(
                    dict(
                        mode=mode,
                        file_bytes=path.stat().st_size,
                        input=pin(data),
                        output=pin(independent.read()),
                        groups=encodings,
                        group_rows=rows,
                        peak=max(peaks),
                        write_peak=peaks[0],
                        read_peak=peaks[1],
                        full_peak=peaks[2],
                        selective_peak=peaks[3],
                        answers=answers,
                    ),
                    default=str,
                ),
                flush=True,
            )
            del reports, read, result, report, independent, frame
            gc.collect()

    # Small schema and null-boundary fixtures are independently inspected. The
    # precision-9 and precision-19 columns exercise INT32 and fixed-width decimal
    # storage while row_id checks the INT64 physical type on every nonempty file.
    edge_cases = (
        ("empty", pa.decimal128(9, 2), []),
        ("all_null", pa.decimal128(9, 2), [None, None, None]),
        ("one_row", pa.decimal128(9, 2), [Decimal("-12.34")]),
        ("precision9", pa.decimal128(9, 2), [Decimal("123456.78"), Decimal("-7654.32"), None]),
        (
            "precision19",
            pa.decimal128(19, 0),
            [Decimal("9300000000000000000"), Decimal("-9300000000000000000"), None],
        ),
    )
    for name, dtype, values in edge_cases:
        data = pa.table(
            {
                "cost": pa.array(values, type=dtype),
                "discount": pa.array(
                    [
                        Decimal(i % 11).scaleb(-2) if v is not None else None
                        for i, v in enumerate(values)
                    ],
                    type=pa.decimal128(15, 2),
                ),
                "row_id": pa.array(range(len(values)), type=pa.int64()),
            }
        )
        with (
            TemporaryDirectory(prefix="writer-check-") as staging,
            sl.context(
                transport="native",
                memory_bytes=64 << 20,
                max_parallelism=2,
            ) as ctx,
        ):
            folder = Path(staging)
            source = folder / "fixture.arrow"
            with pa.ipc.new_file(str(source), data.schema) as out:
                out.write_table(data, max_chunksize=2048)
            path = folder / "result.parquet"
            write_report = ctx.read_arrow_ipc(source).write_parquet(path, check=True)
            parquet = pq.ParquetFile(path)
            assert parquet.schema_arrow == data.schema, (name, parquet.schema_arrow, data.schema)
            assert parquet.read() == data
            assert parquet.metadata.num_rows == len(values)
            for i in range(parquet.num_row_groups):
                group = parquet.metadata.row_group(i)
                assert all(
                    group.column(j).compression == "SNAPPY" for j in range(group.num_columns)
                ), name
                physical = {
                    group.column(j).path_in_schema: group.column(j).physical_type
                    for j in range(group.num_columns)
                }
                assert physical["row_id"] == "INT64", (name, physical)
                if name == "precision9":
                    assert physical["cost"] == "INT32", (name, physical)
                if name == "precision19":
                    assert physical["cost"] == "FIXED_LEN_BYTE_ARRAY", (name, physical)
                # These short/decimal boundary fixtures do not qualify for BSS.
                assert all(
                    "BYTE_STREAM_SPLIT" not in group.column(j).encodings
                    for j in range(group.num_columns)
                ), (name, physical)
            frame = ctx.read_parquet(path)
            parquet_read = frame.collect(check=True)
            assert parquet_read.to_arrow() == data
            native_path = folder / "result.vortex"
            native_report = ctx.read_arrow_ipc(source).write_vortex(native_path, check=True)
            vortex = ctx.read_vortex(native_path)
            native_read = vortex.collect(check=True)
            assert native_read.to_arrow() == data
            reports = [write_report, parquet_read, native_report, native_read]
            for predicate in ("", " WHERE cost < 0"):
                result = ctx.sql(
                    "SELECT SUM(cost) AS total, COUNT(cost) AS n FROM data" + predicate,
                    relations={"data": frame},
                ).collect(check=True, reuse=False)
                reports.append(result)
                selected = [v for v in values if v is not None and (not predicate or v < 0)]
                assert result.to_arrow().to_pylist() == [
                    {"total": sum(selected) if selected else None, "n": len(selected)}
                ], (name, predicate, result.to_arrow().to_pylist(), selected)
            for result in reports:
                fields = result.envelope.field_map
                assert (
                    not result.fallback_attempted
                    and fields.get("external_engine_invoked") == "false"
                )
                assert int(fields["execution_resource_admitted_memory_bytes"]) == 64 << 20
                assert (
                    0
                    <= int(fields["execution_resource_observed_native_peak_reserved_bytes"])
                    <= 64 << 20
                )
            print(
                json.dumps(
                    dict(
                        mode=name,
                        rows=len(values),
                        input=pin(data),
                        parquet=pin(parquet.read()),
                        vortex=pin(native_read.to_arrow()),
                        write_peak=int(
                            write_report.envelope.field_map[
                                "execution_resource_observed_native_peak_reserved_bytes"
                            ]
                        ),
                        read_peak=int(
                            parquet_read.envelope.field_map[
                                "execution_resource_observed_native_peak_reserved_bytes"
                            ]
                        ),
                    ),
                    default=str,
                ),
                flush=True,
            )
            del (
                reports,
                result,
                frame,
                vortex,
                parquet,
                write_report,
                native_report,
                parquet_read,
                native_read,
            )
            gc.collect()


if __name__ == "__main__":
    main(sys.argv[1])
