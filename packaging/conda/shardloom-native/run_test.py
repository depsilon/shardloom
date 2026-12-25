# SPDX-License-Identifier: Apache-2.0
"""Exercise a native Conda or wheel installation against local transform handles."""

import hashlib
import json
from pathlib import Path
import platform
import subprocess
import sys
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
import shardloom as sl
from shardloom import ShardLoomClient, _native
from shardloom.foundry import (
    FoundryBoundaryError,
    FoundryInputSpec,
    FoundryOutputSpec,
    execute_foundry_transform,
    map_foundry_resources,
)


def digest(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            value.update(block)
    return value.hexdigest()


class Regions:
    def arrow(self, *, mode):
        assert mode == "current"
        return pa.table({"key_id": [10, 20], "region": ["a", "b"]})


class Sales:
    end_transaction_rid = "fixture-v1"

    def __init__(self, root: Path):
        self.root = root
        root.mkdir()
        for index, keys in enumerate(([10, 20], [10, 30])):
            pq.write_table(pa.table({"key_id": keys}), root / f"part-{index}.parquet")

    def path(self):
        return self.root


class Output:
    def __init__(self, path: Path, *, accept: bool):
        self.path_for_write_table = path
        self.accept = accept
        self.calls = 0

    def write_table(self, path):
        assert path == self.path_for_write_table
        self.calls += 1
        assert self.calls == 1 and len(list(path.glob("*.parquet"))) == 1
        return self.accept


def check_transform(root: Path) -> None:
    sales = Sales(root / "sales")
    resources = map_foundry_resources(
        container_memory_bytes=128 << 20, max_parallelism=1,
        spill_dir=root, spill_quota_bytes=32 << 20, spill_buffer_bytes=1 << 20,
    )

    def run(output: Output):
        return execute_foundry_transform(
            inputs=[
                FoundryInputSpec("sales", sales, transaction_rid=sales.end_transaction_rid),
                FoundryInputSpec("regions", Regions()),
            ],
            output=FoundryOutputSpec(output),
            resources=resources,
            sql=(
                "SELECT r.region AS region, COUNT(*) AS n "
                "FROM sales AS s JOIN regions AS r ON s.key_id = r.key_id "
                "GROUP BY r.region ORDER BY r.region"
            ),
        )

    dest = Output(root / "accepted", accept=True)
    report = run(dest)
    assert report.transport == "native" and report.query_engine == "shardloom_native"
    assert not report.fallback_attempted and not report.external_engine_invoked
    assert not report.live_foundry_enrollment_proved and not report.foundry_runtime_invoked
    source, lookup = report.inputs
    assert source["physical_file_count"] == 2 and source["logical_relation_bound"]
    assert source["transaction_rid"] == sales.end_transaction_rid
    assert lookup["input_format"] == "arrow" and lookup["read_strategy"] == "arrow"
    assert dest.calls == 1 and report.output["commit_status"] == "handed_to_host"
    assert report.scratch_cleaned and report.output["row_count"] == 2
    assert report.resource_allocation["spill_actions_checked"] == 1
    assert not list(root.glob("shardloom-foundry-job-*"))
    expected = [{"region": "a", "n": 2}, {"region": "b", "n": 1}]
    assert pq.read_table(dest.path_for_write_table).to_pylist() == expected

    rejected = Output(root / "declined", accept=False)
    try:
        run(rejected)
    except FoundryBoundaryError as error:
        assert error.code == "SL_FOUNDRY_PUBLICATION_FAILED"
        assert not error.fallback_attempted and not error.external_engine_invoked
    else:
        raise AssertionError("a declined write cannot succeed")
    assert rejected.calls == 1 and not list(rejected.path_for_write_table.iterdir())
    assert not list(root.glob("shardloom-foundry-job-*"))
    assert pq.read_table(dest.path_for_write_table).to_pylist() == expected


def check_install() -> dict:
    if not __debug__:
        raise RuntimeError("run the package proof without disabling assertions")
    package = Path(sl.__file__).resolve().parent
    library = Path(_native.__file__).resolve()
    assert Path(sys.prefix).resolve() in package.parents
    assert library.parent == package
    assert _native.__version__ == sl.__version__
    assert _native.execution_provider == "shared_shardloom_native"
    client = ShardLoomClient()
    try:
        binary = Path(client.binary_command()[0]).resolve()
        assert package in binary.parents
        assert subprocess.check_output([str(binary), "--version"], text=True).strip() == "shardloom " + sl.__version__
        assert client.smoke_check().fallback_attempted is False
    finally:
        client.close()
    with TemporaryDirectory() as scratch:
        check_transform(Path(scratch))
    return {
        "schema_version": "shardloom.installed_transform_check.v1",
        "status": "passed", "version": sl.__version__,
        "native_library_sha256": digest(library), "cli_sha256": digest(binary),
        "os": platform.system(), "architecture": platform.machine(),
        "libc": " ".join(platform.libc_ver()).strip() if sys.platform == "linux" else None,
        "python": platform.python_version(), "pyarrow": pa.__version__,
        "parquet_files": 2, "readback_rows": 2,
        "declined_write_withdrawn": True, "live_foundry_enrollment_proved": False,
    }


if __name__ == "__main__":
    print(json.dumps(check_install(), sort_keys=True))
