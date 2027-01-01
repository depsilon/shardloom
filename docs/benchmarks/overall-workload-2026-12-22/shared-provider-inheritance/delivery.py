"""Untimed delivery control for native file scans and Arrow IPC consumers."""

import gc
import hashlib
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq
from shardloom import _native as native

ROWS = 65_539
WINDOW = 4 << 20


def arrow_table():
    numbers = pa.array(
        [None if row % 37 == 0 else row * 17 - 9 for row in range(ROWS)],
        type=pa.int64(),
    )
    flags = pa.array(
        [None if row % 41 == 0 else row % 2 == 0 for row in range(ROWS)],
        type=pa.bool_(),
    )
    return pa.table({"n": numbers, "b": flags})


def expected_projection(source):
    return pa.table(
        {
            "projected_n": source["n"],
            "projected_b": source["b"],
            "projected_n_copy": source["n"],
        }
    )


def write_inputs(root, source):
    parquet = root / "source.parquet"
    pq.write_table(source, parquet, row_group_size=3100, data_page_size=4096)

    stripe = root / "source.orc"
    orc.write_table(source, str(stripe), stripe_size=8192, batch_size=1024)

    ipc = root / "source.arrow"
    with pa.OSFile(str(ipc), "wb") as sink:
        with pa.ipc.new_file(sink, source.schema) as writer:
            for offset, size in ((0, 1901), (1901, 3557), (5458, ROWS - 5458)):
                writer.write_table(source.slice(offset, size), max_chunksize=size)

    return (
        (parquet, "parquet", "two_batch_window"),
        (stripe, "orc", "two_batch_window"),
        (ipc, "arrow-ipc", "ordinary_ineligible"),
    )


def export_ipc(plan, window, compression, expected, expected_policy, path):
    sink = pa.BufferOutputStream()
    options = pa.ipc.IpcWriteOptions(compression=compression)
    writer = None
    seen_batches = 0
    retained_alias = None
    position = 0

    with plan.iter_batches(output_window_bytes=window) as stream:
        for native_batch in stream:
            with pa.RecordBatchReader.from_stream(native_batch) as reader:
                if writer is None:
                    assert reader.schema.equals(expected.schema, check_metadata=True)
                    writer = pa.ipc.new_stream(sink, reader.schema, options=options)
                for batch in reader:
                    assert batch.schema.equals(expected.schema, check_metadata=True)
                    assert 0 < batch.num_rows <= 2048
                    if retained_alias is None:
                        retained_alias = batch.column(0).slice(1, min(3, batch.num_rows - 1))
                    assert pa.Table.from_batches([batch]).equals(
                        expected.slice(position, batch.num_rows)
                    )
                    position += batch.num_rows
                    writer.write_batch(batch)
                    seen_batches += 1

        if writer is not None:
            writer.close()

        assert stream.report is not None
        report = stream.report
        policy = report["columnar_output_window_selected_policy"]
        wanted = "ordinary_not_requested" if window == 0 else expected_policy
        assert policy == wanted, (policy, wanted, path)
        exported = report["columnar_export"]
        assert exported["complete"] is True
        assert exported["fallback_attempted"] is False
        assert exported["output_rows"] == ROWS
        assert exported["output_batches"] == seen_batches

    assert seen_batches > 1
    assert position == ROWS
    encoded = sink.getvalue()
    with pa.ipc.open_stream(encoded) as reader:
        restored = reader.read_all()
    assert restored.schema.equals(expected.schema, check_metadata=True)
    assert restored.equals(expected, check_metadata=True)
    assert retained_alias is not None
    assert (
        retained_alias.to_pylist()
        == expected["projected_n"].slice(1, len(retained_alias)).to_pylist()
    )
    return retained_alias, policy, seen_batches, hashlib.sha256(encoded).hexdigest()


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    source = arrow_table()
    expected = expected_projection(source)
    query = "SELECT n AS projected_n, b AS projected_b, n AS projected_n_copy FROM '{path}'"

    with tempfile.TemporaryDirectory(prefix="delivery-s4-") as directory:
        inputs = write_inputs(Path(directory), source)
        for path, provider, expected_policy in inputs:
            ordinary = {}
            for window in (0, WINDOW):
                session = native.Session(native.ExecutionResources(128 << 20, 2))
                plan = session.sql(
                    query.format(path=path),
                    files=[(str(path), provider, None)],
                )
                aliases = []
                for compression in (None, "lz4"):
                    alias, policy, batches, digest = export_ipc(
                        plan, window, compression, expected, expected_policy, str(path)
                    )
                    aliases.append(alias)
                    if window == 0:
                        ordinary[compression] = (batches, digest)
                    else:
                        assert (batches, digest) == ordinary[compression], (path.name, compression)
                    print(path.name, window, compression or "uncompressed", policy, batches, digest)

                plan.release_prepared()
                del plan
                session.close()
                gc.collect()
                assert 0 < session.snapshot()["reserved_bytes"] <= 128 << 20
                for alias in aliases:
                    assert (
                        alias.to_pylist()
                        == expected["projected_n"].slice(1, len(alias)).to_pylist()
                    )
                aliases.clear()
                del alias, aliases
                gc.collect()
                assert session.snapshot()["reserved_bytes"] == 0, session.snapshot()
                del session

    print("All delivery controls passed")


if __name__ == "__main__":
    main()
