# SPDX-License-Identifier: Apache-2.0
"""Physical inputs derived from frozen source files, outside any timed worker.

One file per table, all fields in source order. Check persisted values against
the original, never against a second read by the writer. No reader here
executes queries or computes expectations.
"""
from __future__ import annotations

from contextlib import ExitStack
import json
from pathlib import Path


FORMATS = ("csv", "orc", "avro", "direct-vortex")
# Arrow IPC is already a base format in the original grid. The 111-query
# packet can also derive it from its frozen Parquet inputs.
PHYSICAL_INPUTS = (*FORMATS, "arrow-ipc")


def csv_declaration(table):
    """The text boundary needs explicit types even for all-null fields."""
    from .datasets import SCHEMAS

    names = {"int16": "int64", "struct": "utf8"}
    return {name: names.get(dtype.name, dtype.label) for name, dtype in SCHEMAS[table]}


def representation(schema, kind):
    """Specify the exact stream schema before inspecting any decoded data."""
    import pyarrow as pa

    if kind not in PHYSICAL_INPUTS:
        raise ValueError(f"unknown comparison input {kind}")
    fields = []
    for field in schema:
        dtype, nullable = field.type, field.nullable
        if kind == "csv":
            if pa.types.is_int16(dtype):
                dtype = pa.int64()
            elif pa.types.is_struct(dtype):
                dtype = pa.string()
        elif kind in {"orc", "avro"}:
            if pa.types.is_uint64(dtype):
                # Standard ORC and Avro have no unsigned 64-bit integer.
                dtype = pa.decimal128(20, 0)
            elif kind == "avro" and pa.types.is_int16(dtype):
                dtype = pa.int32()
        fields.append(pa.field(field.name, dtype, nullable))
    return pa.schema(fields)


def text_schema(reader):
    """CSV discovery derives nullability from values, including all-null columns."""
    import pyarrow as pa

    nullable = set()
    rows = 0
    for i in range(reader.num_record_batches):
        batch = reader.get_batch(i)
        rows += batch.num_rows
        nullable.update(i for i, col in enumerate(batch.columns) if col.null_count)
    return pa.schema([field.with_nullable(rows == 0 or i in nullable)
                      for i, field in enumerate(representation(reader.schema, "csv"))])


def _orc_field(field):
    import pyarrow as pa

    dtype = field.type
    attributes = {}
    if not field.nullable:
        attributes[b"shardloom.arrow.required"] = b"true"
    if pa.types.is_timestamp(dtype):
        attributes[b"shardloom.arrow.timestamp.unit"] = dtype.unit.encode()
    if pa.types.is_struct(dtype):
        dtype = pa.struct([_orc_field(child) for child in dtype])
    return pa.field(field.name, dtype, field.nullable, metadata=attributes)


def _json_cell(value):
    if value is None:
        return None
    return json.dumps(value, allow_nan=False, separators=(",", ":"), ensure_ascii=False)


def _csv_batch(batch):
    import pyarrow as pa
    import pyarrow.compute as pc

    columns = []
    for values in batch.columns:
        if pa.types.is_timestamp(values.type):
            values = pc.strftime(values, format="%Y-%m-%dT%H:%M:%SZ")
        elif pa.types.is_list(values.type) or pa.types.is_struct(values.type):
            values = pa.array(map(_json_cell, values.to_pylist()), type=pa.string())
        columns.append(values)
    return pa.RecordBatch.from_arrays(columns, names=batch.schema.names)


def _avro_type(field):
    import pyarrow as pa

    dtype = field.type
    if pa.types.is_struct(dtype):
        result = _avro_record(field.name, dtype)
    elif pa.types.is_list(dtype):
        result = {"type": "array", "items": _avro_type(dtype.value_field)}
    elif pa.types.is_decimal128(dtype):
        result = {"type": "bytes", "logicalType": "decimal",
                  "precision": dtype.precision, "scale": dtype.scale}
    else:
        result = {pa.bool_(): "boolean", pa.int32(): "int", pa.int64(): "long",
                  pa.float64(): "double", pa.string(): "string",
                  pa.timestamp("us"): {"type": "long", "logicalType": "local-timestamp-micros"},
                  pa.date32(): {"type": "int", "logicalType": "date"}}[dtype]
    return ["null", result] if field.nullable else result


def _avro_record(name, fields):
    return {"name": name, "type": "record",
            "fields": [{"name": f.name, "type": _avro_type(f)} for f in fields]}


def _avro_rows(batches, schema):
    import pyarrow as pa

    for batch in batches:
        batch = batch.cast(schema)
        for i, field in enumerate(schema):
            if pa.types.is_timestamp(field.type):
                # Avoid a floating point or timezone round trip in datetime.
                batch = batch.set_column(i, field.name, batch.column(i).cast(pa.int64()))
        yield from batch.to_pylist()


def write_compatibility(src: Path, dst: Path, kind: str):
    """Create only a fresh fixture. The writer is never imported by a request."""
    import pyarrow as pa

    with ExitStack() as stack:
        if src.suffix.lower() == ".parquet" and kind in {"orc", "arrow-ipc"}:
            import pyarrow.parquet as pq

            reader = stack.enter_context(pq.ParquetFile(src))
            schema = representation(reader.schema_arrow, kind)
            batches = reader.iter_batches(batch_size=65_536, use_threads=False)
        else:
            file = stack.enter_context(pa.OSFile(str(src), "rb"))
            reader = pa.ipc.open_file(file)
            schema = representation(reader.schema, kind)
            batches = (reader.get_batch(i) for i in range(reader.num_record_batches))
        if kind == "arrow-ipc":
            out = stack.enter_context(dst.open("xb"))
            writer = stack.enter_context(pa.ipc.new_file(out, schema))
            for batch in batches:
                writer.write_batch(batch)
        elif kind == "csv":
            from pyarrow.csv import CSVWriter

            out = stack.enter_context(dst.open("xb"))
            writer = None
            for batch in batches:
                text = _csv_batch(batch)
                if writer is None:
                    writer = stack.enter_context(CSVWriter(out, text.schema))
                writer.write_batch(text)
        elif kind == "orc":
            from pyarrow.orc import ORCWriter

            out = stack.enter_context(dst.open("xb"))
            tagged = pa.schema([_orc_field(f) for f in schema])
            writer = stack.enter_context(ORCWriter(out, compression="zstd", stripe_size=8 << 20))
            for batch in batches:
                writer.write(pa.Table.from_batches([batch.cast(tagged)]))
        elif kind == "avro":
            from fastavro import writer

            with dst.open("xb") as out:
                writer(out, _avro_record("Source", schema), _avro_rows(batches, schema),
                       codec="snappy", sync_interval=256 << 10, sync_marker=b"ShardLoomFixture")
        else:
            raise ValueError("invalid compatibility writer")


def original_values(observed, schema, kind):
    """Invert storage-only representations and compare original typed values."""
    import pyarrow as pa

    if kind == "csv":
        for i, field in enumerate(schema):
            if pa.types.is_struct(field.type):
                raw = observed.column(i).to_pylist()
                values = pa.array([None if s is None else json.loads(s) for s in raw], type=field.type)
                if raw != [_json_cell(v) for v in values.to_pylist()]:
                    raise ValueError("noncanonical or lossy nested CSV value")
                observed = observed.set_column(i, field, values)
    return observed.cast(schema, safe=True)


def write_input(src: Path, dst: Path, kind: str, native, memory_bytes: int, parallelism: int):
    """Persist one input independently of its subsequent streamed readback."""
    if dst.exists() or dst.is_symlink():
        raise FileExistsError(dst)
    if kind != "direct-vortex":
        write_compatibility(src, dst, kind)
        return {}
    from .adapters import source_format
    from .evidence import no_fallback

    source = source_format(src)
    if source not in {"parquet", "arrow-ipc"}:
        raise ValueError("direct Vortex generation requires Parquet or Arrow IPC")
    session = native.Session(native.ExecutionResources(memory_bytes, parallelism))
    try:
        plan = session.plan(native.Relation.scan(str(src)), files=[(str(src), source, None)])
        report = dict(plan.write(dst, "write_vortex", timeout=600))
        no_fallback(report)
        return report
    finally:
        session.close()


def check_source(fields, kind):
    """Compatibility inputs must be consumed directly by the native scan."""
    from .evidence import no_fallback

    no_fallback(fields)
    if kind not in PHYSICAL_INPUTS:
        raise ValueError("unknown format in read proof")
    if kind == "direct-vortex":
        if (fields.get("native_source_demand_prepared_input_bytes_written", "0") != "0"
                or fields.get("native_source_demand_formats")):
            raise ValueError("Vortex request took a compatibility reader")
    else:
        if set(fields.get("native_source_demand_formats", "").split(",")) != {kind}:
            raise ValueError("demand reader differs from declared source")
        if str(fields.get("native_source_demand_prepared_input_bytes_written")) != "0":
            raise ValueError("missing direct-read proof or unexpected input preparation")


def prepare_input(job, native):
    """Separate writer imports, source checks and persistence from scoring."""
    from local_uat_storage import require_local_path
    from .datasets import file_hash
    from .evidence import identity
    import sys

    kind = job["comparison_input"]
    (path,) = job["source_paths"]
    src, dst = Path(path), Path(job["native_path"])
    if (kind not in PHYSICAL_INPUTS or dst.suffix != suffix(kind)
            or require_local_path(dst, Path.home(), sys.platform) != dst):
        raise ValueError("invalid comparison input destination")
    if file_hash(src) != job["original_sha256"]:
        raise ValueError("original source file changed")
    isolated = kind == "avro" and job.get("writer_packages")
    if isolated:
        sys.path.insert(0, job["writer_packages"])
    try:
        report = write_input(src, dst, kind, native, job["memory_bytes"], job["parallelism"])
    finally:
        if isolated:
            sys.path.pop(0)
    return {"status": "passed", "input": identity(dst), "write_report": report,
            "comparison_engine_invoked": False}


def suffix(kind):
    return {"direct-vortex": ".vortex", "arrow-ipc": ".ipc"}.get(kind, "." + kind)
