# ShardLoom Python

Use SQL or lazy DataFrames in Python with the ShardLoom engine. Read, transform,
query, and write data through familiar interfaces and supported formats. Start
with `sl.context(...)` and select the resource settings that suit your workload.

<a id="local-use"></a>

## Install

<!-- BEGIN SHARDLOOM RELEASE -->
Published **1.3.0**. [Install and platform requirements](https://shardloom.io/field-guide/start-local-proof).

```sh
python -m pip install shardloom==1.3.0
```

- macOS 26 or newer, Apple silicon; CPython 3.10 or newer; native or subprocess.

- Linux x86_64, glibc 2.39 or newer; CPython 3.10 or newer; native or subprocess.

- Windows x86_64; CPython 3.13; subprocess.

The example selects native execution. Use `transport="subprocess"` for the Windows CLI-backed package.
<!-- END SHARDLOOM RELEASE -->

<a id="cli-backed-client-installation-and-configuration"></a>
<a id="public-local-runtime-universal-ingest-into-a-vortex-middle"></a>

## First query

<!-- BEGIN SHARDLOOM QUICKSTART -->
```python
from pathlib import Path
from tempfile import TemporaryDirectory
import shardloom as sl

workspace = TemporaryDirectory(prefix="shardloom-orders-")
orders = Path(workspace.name) / "orders.csv"
orders.write_text("order_id,status\n1,paid\n2,pending\n3,paid\n", encoding="utf-8")

# Illustrative caller choices: 256 MiB and two execution lanes.
ctx = sl.context(transport="native", memory_bytes=256 << 20, max_parallelism=2)

paid = ctx.read_csv(orders).filter(sl.col("status") == "paid").sort("order_id")
result = paid.collect(check=True)
print(result.to_rows())

ctx.close()
workspace.cleanup()
```

Expected values:

```python
({'order_id': 1, 'status': 'paid'}, {'order_id': 3, 'status': 'paid'})
```
<!-- END SHARDLOOM QUICKSTART -->

Reading, filtering, and sorting describe the work; `collect()` executes it.
Example resources are caller choices, not defaults. See the
[first workflow](https://shardloom.io/field-guide/start-local-proof) for SQL,
writing results, and reopening a data file.

**Current source builds** also accept `sl.context()` for local execution.
You can set just memory, just parallelism or both. ShardLoom chooses any missing
values when work begins. Use both settings with the published 1.3.0 package.

## More tasks

- [Python and DataFrames](https://shardloom.io/field-guide/python-surface)
- [Reading and writing data](https://shardloom.io/field-guide/runtime-and-io)
- [Memory and parallelism](https://shardloom.io/field-guide/resources)
- [Reference](https://shardloom.io/field-guide/reference)
- [Limitations](https://shardloom.io/field-guide/limitations)
- [Development](https://shardloom.io/field-guide/development)

## 1.4.0 source preview

In a matching native source build, `frame.explain(check=True)` shows which
inputs a query references before it opens files or consumes batches.
See the [1.4.0 release notes](https://github.com/depsilon/shardloom/blob/main/docs/release/v1.4.0-release-notes.md)
for local resource selection, Arrow IPC snapshots and execution changes.

## New in 1.3.0

Pass named scalar parameters and query-local DataFrames to `ctx.sql(...)`
with `parameters=` and `relations=`. The same plan can read a local file or
a supported Iceberg, Delta Lake or Hudi snapshot.
[SQL and DataFrame composition](https://github.com/depsilon/shardloom/blob/v1.3.0/docs/reference/connected-programming.md) ·
[Local table snapshots](https://shardloom.io/field-guide/local-tables).

The five-interface example checks the same two ordered rows through each
interface, then reopens two outputs and an explicitly prepared Vortex file.
It passes with the installed macOS ARM64 GitHub wheel and its bundled CLI.
[Run the tagged example](https://github.com/depsilon/shardloom/blob/v1.3.0/examples/source-interfaces/run.py).

<a id="source-only-native-python-api"></a>

<a id="native-python-api"></a>

## Typed Python embedding

The optional `shardloom.native` API embeds the same engine with typed plans and
engine-owned columnar results. Arrow export is an explicit conversion. See the
[embedding guide](https://shardloom.io/field-guide/embedding) and
[source-build instructions](https://github.com/depsilon/shardloom/blob/main/docs/getting-started/source-checkout-install.md#optional-native-python-binding).

Published `1.3.0` packages add dense Float16/Float32/Float64 vectors,
declared embedding identity, fixed- and variable-shape tensors, sparse coordinates,
affine quantization codes, inline binary content and nested values through native
data workflows, alongside pure-AST SQL binding, native hash joins and partitioned
windows, binary Arrow IPC worker batches, resident `LayoutReader` reuse, `16K`–`64K`
Vortex spill, and optional AI/Foundry/portable-worker surfaces.
See [rich-column declarations and output fidelity](https://github.com/depsilon/shardloom/blob/main/docs/reference/rich-columns.md).
These capabilities ship in the published 1.3.0 packages ([release notes](https://github.com/depsilon/shardloom/blob/main/docs/release/v1.3.0-release-notes.md), [publication verification](https://github.com/depsilon/shardloom/blob/main/docs/release/v1.3.0-publication-verification.md)).

Variable-shape tensor declarations passed local, installed-package and hosted
integration checks in PR #1662 and are included in the published 1.3.0 native Linux and
macOS wheels and matching source builds. See the
[variable-shape tensor guide](https://github.com/depsilon/shardloom/blob/main/docs/reference/variable-shape-tensors.md).

Explicit `types.float16()` declarations require exactly representable values.
Use lists of fixed-size vectors or embeddings for several vectors per row. The
[rich-vector example](https://github.com/depsilon/shardloom/blob/main/python/examples/float16_vectors.py)
creates, selects, writes and reopens those values, sparse vectors and quantized
vectors in the published 1.3.0 native wheels or a matching source build. Sparse coordinate order and duplicates are
preserved under the declared index policy; quantized codes and scale/zero-point
parameters retain their original types. Vector arithmetic, quantization and
dequantization remain separate capabilities.

## Application batch functions

Published 1.3.0 native Python wheels support explicitly trusted, deterministic, row-preserving
Python callables through `ctx.batch_functions.register(...)` and
`frame.map_batches(function)`. Rust callbacks use the same native operator.
Declare ordered input/output schemas, null behavior, version and resource limits;
the callable runs only during an action. See the
[example and ownership contract](https://github.com/depsilon/shardloom/blob/main/docs/reference/application-batch-functions.md).
This in-process API requires the Linux or macOS native Python wheel or a
matching source build.

<a id="package-build-smoke"></a>
<a id="local-analytics-benchmark"></a>
<a id="quickstart-proof"></a>
<a id="test"></a>

## Contributor tooling

- [Local source rehearsal](https://github.com/depsilon/shardloom/blob/main/docs/release/local-source-rehearsal.md)
- [Source checkout and install](https://github.com/depsilon/shardloom/blob/main/docs/getting-started/source-checkout-install.md)
- [Benchmarks](https://github.com/depsilon/shardloom/tree/main/docs/benchmarks)
- [Python tests](https://github.com/depsilon/shardloom/tree/main/python/tests)
