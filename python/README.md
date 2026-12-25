# ShardLoom Python

Use SQL or lazy DataFrames in Python with the ShardLoom engine.
You can combine both in one Rust execution plan. Start with `sl.context()`
to run locally. ShardLoom can choose a memory budget and worker limit,
or you can set either one.

<a id="local-use"></a>

## Install

<!-- BEGIN SHARDLOOM RELEASE -->
Published **1.4.0**. [Install and platform requirements](https://shardloom.io/field-guide/start-local-proof).

```sh
python -m pip install shardloom==1.4.0
```

- macOS 26 or newer, Apple silicon; CPython 3.10 or newer; native or subprocess.

- Linux x86_64, glibc 2.39 or newer; CPython 3.10 or newer; native or subprocess.

- Windows x86_64; CPython 3.13; subprocess.

The example uses the native extension on Linux and macOS and the bundled CLI on Windows.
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

ctx = sl.context()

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

Reading, filtering and sorting describe the work. `collect()` executes it.
ShardLoom chooses a memory budget and a parallelism limit when local execution
begins. Supply either limit or both on `sl.context(...)` to control that choice.
The [first workflow](https://shardloom.io/field-guide/start-local-proof) also
shows how to query with SQL, write the results and reopen the file.

For differences between the published wheel and a checkout, see the
[support matrix and saved-state guide](https://github.com/depsilon/shardloom/blob/main/docs/release/public-status-matrix.md#using-a-checkout-after-140).

## More tasks

- [Python and DataFrames](https://shardloom.io/field-guide/python-surface)
- [Reading and writing data](https://shardloom.io/field-guide/runtime-and-io)
- [Memory and parallelism](https://shardloom.io/field-guide/resources)
- [Reference](https://shardloom.io/field-guide/reference)
- [Limitations](https://shardloom.io/field-guide/limitations)
- [Development](https://shardloom.io/field-guide/development)

## New in 1.4.0

On a native wheel, `frame.explain(check=True)` shows which inputs a query
references before it opens files or consumes batches. See the
[release notes](https://github.com/depsilon/shardloom/blob/main/docs/release/v1.4.0-release-notes.md)
for local resource selection, Arrow IPC snapshots and shared execution changes.
[Publication verification](https://github.com/depsilon/shardloom/blob/main/docs/release/v1.4.0-publication-verification.md)

## Compose queries and reuse data

On the **native Linux and macOS wheels**, bind a DataFrame to a SQL statement
with `relations=` and pass a typed scalar with `parameters=`. The
[repeat buyers example](https://github.com/depsilon/shardloom/blob/main/examples/paid-orders/repeat-buyers.py)
filters orders, groups them with SQL, writes Vortex and reopens the committed
file. The [first workflow](https://shardloom.io/field-guide/start-local-proof)
also shows SQL over a file for the bundled CLI transport.

- [SQL and DataFrame composition](https://github.com/depsilon/shardloom/blob/v1.4.0/docs/reference/connected-programming.md)
- [Local Iceberg, Delta Lake and Hudi snapshots](https://shardloom.io/field-guide/local-tables)
- [Compare five interfaces](https://github.com/depsilon/shardloom/blob/v1.4.0/examples/source-interfaces/run.py)
  with two outputs from one action and an explicitly prepared Vortex file.

<a id="source-only-native-python-api"></a>

<a id="native-python-api"></a>

## Typed Python embedding

The optional `shardloom.native` API embeds the same engine with typed plans and
engine-owned columnar results. Arrow export is an explicit conversion. See the
[embedding guide](https://shardloom.io/field-guide/embedding) and
[source-build instructions](https://github.com/depsilon/shardloom/blob/main/docs/getting-started/source-checkout-install.md#optional-native-python-binding).

The native Python API supports dense Float16/Float32/Float64 vectors,
declared embedding identity, fixed- and variable-shape tensors, sparse coordinates,
affine quantization codes, inline binary content and nested values through native
data workflows, alongside pure-AST SQL binding, native hash joins and partitioned
windows, binary Arrow IPC worker batches, resident `LayoutReader` reuse, `16K`–`64K`
Vortex spill, and optional AI/Foundry/portable-worker surfaces.
See [rich-column declarations and output fidelity](https://github.com/depsilon/shardloom/blob/main/docs/reference/rich-columns.md).

Variable-shape tensor declarations passed local, installed-package and hosted
integration checks in PR #1662 and are included in the published 1.4.0 native Linux and
macOS wheels and matching source builds. See the
[variable-shape tensor guide](https://github.com/depsilon/shardloom/blob/main/docs/reference/variable-shape-tensors.md).

Explicit `types.float16()` declarations require exactly representable values.
Use lists of fixed-size vectors or embeddings for several vectors per row. The
[rich-vector example](https://github.com/depsilon/shardloom/blob/main/python/examples/float16_vectors.py)
creates, selects, writes and reopens those values, sparse vectors and quantized
vectors in the published 1.4.0 native wheels or a matching source build. Sparse coordinate order and duplicates are
preserved under the declared index policy; quantized codes and scale/zero-point
parameters retain their original types. Vector arithmetic, quantization and
dequantization remain separate capabilities.

## Application batch functions

Published 1.4.0 native Python wheels support explicitly trusted, deterministic, row-preserving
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
