# Building ShardLoom Conda packages locally

These recipes build from the current checkout. They support local verification
of [native ShardLoom in Foundry](../../docs/architecture/native-foundry-integration-2026-10-25.md)
and the separate command-line installation. Both use the Rust workspace version.
Run `python scripts/sync_workspace_package_versions.py --check` before building.

| Choose | Installs | Use |
| --- | --- | --- |
| `shardloom-native` | Python package, native extension and bundled CLI | Single-node transforms and in-process SQL or DataFrame calls on supported Unix platforms |
| `shardloom` | Matched `shardloom-cli` and `shardloom-python` packages | Standalone CLI with a Python client that can call it as a subprocess |
| `shardloom-cli` | Rust executable | Standalone command-line tasks |
| `shardloom-python` | Python client only | Supply the executable separately |

Install the native package and the split Python client in separate environments.
They own the same Python import. Only the native package provides `shardloom._native`.
The Python ABI floor for that package is CPython 3.10. PyArrow is a test
dependency and a consumer dependency when exchanging Arrow data.

## Local checks

Use a fresh, absolute path on nonsynced storage for the channel and
[build output](../../docs/architecture/local-development-storage.md).
The following example uses Bash with Conda and conda-build installed.
Both native builds fetch the locked crates before compiling offline. On macOS
set `CONDA_BUILD_SYSROOT` to the SDK directory returned by
`xcrun --sdk macosx --show-sdk-path`.

```bash
export CONDA_BLD_PATH="$HOME/LocalData/shardloom/conda-build"
channel="$HOME/LocalData/shardloom/conda-channel"
options=(--no-anaconda-upload --override-channels -c conda-forge
         --python 3.10 -m packaging/conda/variants.yaml --output-folder "$channel")
conda build "${options[@]}" packaging/conda/shardloom-native
conda build "${options[@]}" packaging/conda/shardloom-cli
conda build "${options[@]}" packaging/conda/shardloom-python
conda build -c "file://$channel" "${options[@]}" packaging/conda/shardloom
```

The [installed native test](shardloom-native/run_test.py) verifies the
extension and CLI inside the test prefix. It executes a grouped transform
against a declared Arrow handle, checks the native spill grant and scratch
cleanup, publishes one Parquet directory and checks
every returned row with PyArrow. The test host supplies local handles.
Use an authorized Foundry enrollment to verify real transaction semantics,
the build and execution environments, CPU, Python, libc and Arrow exchange.

`shardloom release-plan --format json` exposes the
`shardloom.conda_build_install_certification.v1` report. Public distribution
requires a tagged archive, source hash, version alignment, license review,
provenance attestation and human approval. These local builds do not update
that certification or create a feedstock.

No package publication is authorized by this directory.
