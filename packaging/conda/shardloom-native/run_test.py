# SPDX-License-Identifier: Apache-2.0
"""Exercise the installed native package from the Conda test prefix."""

from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
import shardloom as sl
from shardloom import ShardLoomClient, _native
from shardloom.foundry import (
    FoundryInputSpec,
    FoundryOutputSpec,
    execute_foundry_transform,
    map_foundry_resources,
)


class Input:
    def arrow(self, *, mode):
        assert mode == "current"
        return pa.table({"region": ["a", "a", "b"], "amount": [2, 5, 9]})


class Output:
    def __init__(self, path: Path):
        self.path_for_write_table = path
        self.calls = 0

    def write_table(self, path):
        assert path == self.path_for_write_table
        self.calls += 1
        assert self.calls == 1


def check_install() -> None:
    if not __debug__:
        raise RuntimeError("run the package proof without disabling assertions")
    package = Path(sl.__file__).resolve().parent
    assert Path(sys.prefix).resolve() in package.parents
    assert Path(_native.__file__).resolve().parent == package
    assert _native.__version__ == sl.__version__
    client = ShardLoomClient()
    try:
        binary = Path(client.binary_command()[0]).resolve()
        assert package in binary.parents
        assert subprocess.check_output([str(binary), "--version"], text=True).strip() == "shardloom " + sl.__version__
        assert client.smoke_check().fallback_attempted is False
    finally:
        client.close()

    with TemporaryDirectory() as scratch:
        dest = Output(Path(scratch) / "transaction")
        report = execute_foundry_transform(
            inputs=[FoundryInputSpec("records", Input())],
            output=FoundryOutputSpec(dest),
            resources=map_foundry_resources(
                container_memory_bytes=128 << 20, max_parallelism=1,
                spill_dir=scratch, spill_quota_bytes=32 << 20, spill_buffer_bytes=1 << 20,
            ),
            sql="SELECT region, COUNT(*) AS n FROM records GROUP BY region ORDER BY region",
        )
        assert report.transport == "native" and not report.fallback_attempted
        assert not report.external_engine_invoked and not report.live_foundry_enrollment_proved
        assert dest.calls == 1 and report.output["commit_status"] == "handed_to_host"
        assert report.scratch_cleaned and report.output["row_count"] == 2
        assert report.resource_allocation["spill_actions_checked"] == 1
        assert not list(Path(scratch).glob("shardloom-foundry-job-*"))
        assert pq.read_table(dest.path_for_write_table).to_pylist() == [
            {"region": "a", "n": 2}, {"region": "b", "n": 1},
        ]


if __name__ == "__main__":
    check_install()
    print(f"Verified ShardLoom {sl.__version__} native extension, CLI and Foundry Parquet readback (2 rows).")
