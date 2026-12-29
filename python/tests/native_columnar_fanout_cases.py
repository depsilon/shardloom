# SPDX-License-Identifier: Apache-2.0
"""Check the source work and ownership of a ranked multi-output request."""

import json
from pathlib import Path
import tempfile

if __package__:
    from .native_group_dictionary_cases import write_columnar_inputs
else:
    from native_group_dictionary_cases import write_columnar_inputs


def source_work(test, fields, source, columns):
    """These counters cover the source only. Writer bytes depend on the sink."""
    def number(name):
        return int(fields[name])

    if source == "vortex":
        files = json.loads(fields["local_primitive_native_io_file_scans_json"])
        test.assertEqual(len(files["sources"]), 1)
        test.assertEqual(len(files["contracts"]), 2)
        phases = {contract["route"]: contract for contract in files["contracts"]}
        rank, payload = phases["sort"], phases["sort_payload"]
        keys = {"priority", "subrank"}
        for contract in (rank, payload):
            test.assertEqual(contract["source"], 0)
            test.assertEqual(contract["available_columns"], len(columns) + 1)
            test.assertEqual(contract["provider_scan_invocations"], 1)
        test.assertCountEqual(rank["projected_columns"], keys)
        test.assertEqual(rank["delivered_rows"], rank["source_rows"])
        test.assertEqual(payload["delivered_rows"], 37)
        test.assertEqual(set(payload["projected_columns"]) | keys, set(columns))
        scan = files["sources"][0]
        test.assertGreater(scan["completed_read_bytes"], 0)
        return (scan["completed_read_requests"], scan["completed_read_bytes"])
    test.assertEqual(number("native_source_demand_sources"), 1)
    test.assertEqual(number("native_source_demand_available_columns"), len(columns) + 1)
    test.assertEqual(number("native_source_demand_projected_columns"), len(columns))
    test.assertEqual(number("native_source_demand_prepared_input_bytes_written"), 0)
    test.assertGreater(number("native_source_demand_data_read_bytes"), 0)
    if source == "parquet":
        test.assertEqual(number("native_source_ranked_sources"), 1)
        test.assertEqual(number("native_source_ranked_rank_columns"), 2)
        test.assertEqual(number("native_source_ranked_selected_rows"), 40)
        test.assertEqual(number("native_source_ranked_payload_rows"), 40)
    return {k: number("native_source_" + k) for k in (
        "demand_row_groups_read", "demand_rows_decoded", "demand_data_read_requests",
        "demand_data_read_bytes", "ranked_rank_group_visits", "ranked_payload_group_visits",
        "ranked_rank_read_bytes", "ranked_payload_read_bytes",
    )}


def check_readback(test, targets, wanted):
    import pyarrow.orc as orc
    import pyarrow.parquet as parquet
    import shardloom as sl

    with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=1) as reader:
        for fmt, path in targets.items():
            with test.subTest(output=fmt):
                table = getattr(reader, "read_" + fmt)(path).collect(check=True).to_arrow()
                test.assertEqual(table.column_names, list(wanted[0]))
                test.assertEqual(table.to_pylist(), wanted)
                if fmt == "parquet":
                    test.assertEqual(parquet.ParquetFile(path).read().to_pylist(), wanted)
                elif fmt == "orc":
                    test.assertEqual(orc.ORCFile(path).read().to_pylist(), wanted)
                elif fmt == "arrow_ipc":
                    with test.pa.ipc.open_file(path) as ipc:
                        test.assertEqual(ipc.read_all().to_pylist(), wanted)


def wide_prefix_fixture(test):
    """A short final group replaces tied winners across batch boundaries."""
    size = 49171
    ids = list(range(size))
    primary = [i % 211 for i in ids]
    secondary = [None if i % 29 == 0 else (19 * i) % 23 for i in ids]
    # Only the final, short page introduces a larger leading key. The
    # first ties straddle multiple batches and duplicate complete keys.
    primary[-9:] = [211] * 9
    narrow = {"seq": ids, "priority": primary, "subrank": secondary}
    payload = {f"amount{i}": [None if (r + i) % 13 == 0 else r - 7 * i for r in ids]
               for i in range(12)}
    table = test.pa.table({**narrow, **payload})
    expected = sorted(ids, key=lambda row: (-primary[row], secondary[row] is not None,
                                             -(secondary[row] or 0)))[3:40]
    wanted = table.take(test.pa.array(expected)).to_pylist()
    return table, wanted


def write_outputs(test, source, columns, api, paths):
    import shardloom as sl

    order = "ORDER BY priority DESC NULLS FIRST, subrank DESC NULLS FIRST LIMIT 37 OFFSET 3"
    sql = f"SELECT {', '.join(columns)} FROM '{source}' {order}"
    if api == "cli":
        with test.fresh_cli() as cli:
            return sl.sql(sql, client=cli).fanout(paths, check=True).envelope.field_map
    if api in ("frame", "sql"):
        with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            if api == "frame":
                query = (ctx.read(source).select(*columns)
                         .sort("priority", "subrank", descending=True, nulls="first")
                         .limit(37, offset=3))
            else:
                query = ctx.sql(sql)
            return query.fanout(paths, reuse=False, check=True).envelope.field_map

    native = test.native
    session = native.Session(native.ExecutionResources(128 << 20, 2))
    try:
        if api == "typed":
            projected = [(name, native.Expression.column(name)) for name in columns]
            query = (native.Relation.scan(str(source)).project(projected)
                     .sort([("priority", True, "first"), ("subrank", True, "first")])
                     .limit(37, offset=3))
            plan = session.plan(query)
        else:
            plan = session.workflow(["sql", "--sql", sql, "--request", "collect",
                                     "--bounded", "true", "--memory-bytes", str(128 << 20),
                                     "--max-parallelism", "2"])
        before = session.snapshot()["completed_executions"] or 0
        report = plan.write_many([(path, "write_" + name) for name, path in paths.items()])
        test.assertEqual(session.snapshot()["completed_executions"], before + 1)
        return report
    finally:
        session.close()


def check_delivery(test, fields, count, rows):
    test.assertEqual(fields["fallback_attempted"], "false")
    test.assertEqual(fields["external_engine_invoked"], "false")
    prefix = "native_vortex_result_export_"
    test.assertEqual(int(fields[prefix + "execution_count"]), 1)
    test.assertEqual(int(fields[prefix + "target_count"]), count)
    if count > 1:
        test.assertEqual(fields[prefix + "execution_model"], "native_query_once_with_credited_result_replay")
        test.assertEqual(int(fields[prefix + "replay_count"]), count)
        test.assertEqual(int(fields[prefix + "replay_rows_detached"]), rows)
    else:
        test.assertEqual(fields[prefix + "execution_model"], "native_query_once_direct_output")


def check_ranked_fanout(test):
    data, wanted = wide_prefix_fixture(test)
    table = data.append_column("unused", test.pa.array([f"skip/{i}" for i in range(len(data))]))
    formats = ("vortex", "parquet", "arrow_ipc", "orc")
    with tempfile.TemporaryDirectory(prefix="shardloom-ranked-output-") as directory:
        root = Path(directory)
        for source, path in write_columnar_inputs(test, root, table):
            reference, results = None, []
            for api in ("frame", "sql", "typed", "workflow", "cli"):
                for outputs in (formats[:1], formats):
                    with test.subTest(source=source, api=api, outputs=len(outputs)):
                        dest = root / f"{source}-{api}-{len(outputs)}"
                        dest.mkdir()
                        targets = {name: dest / f"output.{name}" for name in outputs}
                        # A fresh owner prevents a previous write from warming the scan.
                        fields = write_outputs(test, path, data.column_names, api, targets)
                        check_delivery(test, fields, len(targets), len(wanted))
                        work = source_work(test, fields, source, data.column_names)
                        if reference is None:
                            reference = work
                        test.assertEqual(work, reference)
                        test.assertEqual(set(dest.iterdir()), set(targets.values()))
                        results.append(targets)
            path.unlink()
            for targets in results:
                with test.subTest(source=source, request=targets["vortex"].parent.name):
                    check_readback(test, targets, wanted)
