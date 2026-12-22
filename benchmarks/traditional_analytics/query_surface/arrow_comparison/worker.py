# SPDX-License-Identifier: Apache-2.0
"""Measure a registered query once. Export and validate the same completed result."""

from __future__ import annotations

from contextlib import ExitStack
import json
from pathlib import Path
import sys
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
sys.path[:0] = [str(ROOT / "scripts"), str(HERE.parents[1])]

from query_surface.arrow_comparison.fixture import MEMORY_GB, THREADS, answer, contract, verify_answers


def register(engine, root, stack):
    fact, dim = (str(root / f"{name}.parquet") for name in ("fact", "dim"))
    if engine == "ShardLoom":
        import shardloom as sl

        ctx = stack.enter_context(sl.context(engine="auto", memory_gb=MEMORY_GB, max_parallelism=THREADS))
        sources = {"fact": ctx.read_parquet(fact), "dim": ctx.read_parquet(dim)}
        return lambda name, sql: ctx.sql(sql, relations=sources)
    if engine == "Polars":
        import polars as pl

        if pl.thread_pool_size() != THREADS:
            raise ValueError("unexpected Polars pool size")
        ctx = pl.SQLContext(fact=pl.scan_parquet(fact), dim=pl.scan_parquet(dim))

        def declare(name, sql):
            if name == "window":
                # The supplied Polars comparison declares an ordinal rank.
                # id is unique, so no tie-breaking or NULL convention can differ.
                return (pl.scan_parquet(fact).filter(pl.col("id") < 10_000)
                        .with_columns(pl.col("id").rank("ordinal").over("bucket").alias("rn"))
                        .sort("id").select("id", "bucket", "rn"))
            return ctx.execute(sql, eager=False)

        return declare
    if engine == "DuckDB":
        import duckdb

        db = duckdb.connect(config={"threads": THREADS, "memory_limit": "2GB"})
        stack.callback(db.close)
        for name, path in (("fact", fact), ("dim", dim)):
            quoted = path.replace("'", "''")
            db.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{quoted}')")
        return lambda name, sql: db.sql(sql)
    if engine == "DataFusion":
        import datafusion as df

        config = df.SessionConfig().with_target_partitions(THREADS).with_repartition_file_scans(True)
        ctx = df.SessionContext(config)
        ctx.register_parquet("fact", fact)
        ctx.register_parquet("dim", dim)
        return lambda name, sql: ctx.sql(sql)
    raise ValueError("unknown benchmark engine")


def observe(engine, declare, name, sql, *, encode_answer=answer):
    start = time.perf_counter_ns()
    plan = declare(name, sql)
    bound = time.perf_counter_ns()
    if engine in ("ShardLoom", "Polars"):
        result = plan.collect(reuse=False, check=True) if engine == "ShardLoom" else plan.collect()
        collected = time.perf_counter_ns()
        table = result.to_arrow()
    else:
        # This call includes execution. There is no separate public collect clock.
        collected = None
        table = plan.to_arrow_table()
    done = time.perf_counter_ns()
    observation = dict(
        declaration_ns=bound - start,
        collect_ns=None if collected is None else collected - bound,
        arrow_export_ns=None if collected is None else done - collected,
        sql_to_arrow_ns=done - start,
        schema=str(table.schema),
        answer=encode_answer(table.column_names, (col.to_pylist() for col in table.columns)),
    )
    if engine == "ShardLoom":
        envelope = result.envelope
        # The typed report populates field_map even when legacy fields are empty.
        legacy = {item.key: item.value for item in envelope.fields}
        fields = dict(envelope.field_map)
        if (envelope.fallback.attempted or envelope.fallback.allowed or envelope.fallback.engine is not None
                or len(legacy) != len(envelope.fields)
                or any(fields[key] != value for key, value in legacy.items())):
            raise ValueError("ambiguous or unsafe ShardLoom result")
        observation["fields"] = fields
    return observation


def run(job):
    # Import the installed package before loading the source harness. The native
    # worker never imports an external engine or solicits an external answer.
    from importlib import metadata

    import pyarrow
    from query_surface.arrow_comparison.fixture import ENGINES

    engine = job["engine"]
    if engine not in ENGINES or pyarrow.__version__ != contract()["versions"]["pyarrow"]:
        raise ValueError("unrecognized engine or Arrow version")
    if metadata.version(engine.lower()) != job["version"]:
        raise ValueError("worker version differs from the admitted distribution")
    if engine == "ShardLoom":
        import shardloom._native as native

        if Path(native.__file__).resolve() != Path(job["library"]):
            raise ValueError("wrong installed native library")
        from query_surface.arrow_comparison.report import validate_native
    cases = contract()["sql"]
    expected = verify_answers(job["rows"], job["answers"])
    with ExitStack() as stack:
        declare = register(engine, Path(job["path"]), stack)
        for name, sql in cases.items():
            row = {"query": name, "rows": job["rows"], "engine": engine}
            try:
                row.update(observe(engine, declare, name, sql))
                if row["answer"] != expected[name]:
                    raise ValueError("ordered names or complete values differ from independent answer")
                if engine == "ShardLoom":
                    validate_native(row)
                row["status"] = "passed"
            except Exception as exc:
                row.update(status="failed", error=f"{type(exc).__name__}: {str(exc)[:1000]}")
            print(json.dumps(row, allow_nan=False, separators=(",", ":")), flush=True)


if __name__ == "__main__":
    run(json.loads(Path(sys.argv[1]).read_bytes()))
