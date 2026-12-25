# ShardLoom

[![CI](https://github.com/depsilon/shardloom/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/depsilon/shardloom/actions/workflows/ci.yml?query=branch%3Amain)
[![PyPI](https://img.shields.io/pypi/v/shardloom?label=PyPI)](https://pypi.org/project/shardloom/)
[![Python client versions](https://img.shields.io/pypi/pyversions/shardloom?label=Python%20client)](https://shardloom.io/field-guide/start-local-proof/)
[![Homebrew](https://img.shields.io/badge/Homebrew-depsilon%2Ftap%2Fshardloom-2f4f4f)](https://github.com/depsilon/homebrew-tap)
[![Website](https://img.shields.io/badge/website-shardloom.io-0f766e)](https://shardloom.io/)
[![Field Guide](https://img.shields.io/badge/docs-field_guide-2563eb)](https://shardloom.io/field-guide/)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Patent Pending](https://img.shields.io/badge/patent--pending-designs-7c3aed)](#license)

**ShardLoom is a single-node analytical engine for SQL and DataFrames.**

Read files where they are, combine SQL and DataFrame operations in one plan,
and write the result as Vortex or another supported format. The Python API,
CLI and embedded applications share the Rust engine. If ShardLoom cannot
execute a query, it returns an error. It never delegates the query to another
engine.

The published technical preview covers [local workflows](docs/release/public-status-matrix.md).
[Install and run](https://shardloom.io/field-guide/start-local-proof/) ·
[Field guide](https://shardloom.io/field-guide/) ·
[Limitations](https://shardloom.io/field-guide/limitations/)

## First query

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

Reading, filtering and sorting build a lazy plan. `collect()` runs it.
`to_rows()` converts this small result to Python dictionaries. For a larger
result, [stream batches or write a file](https://shardloom.io/field-guide/runtime-and-io/).

## Combine a DataFrame and SQL

Which customers paid for at least two orders? A DataFrame selects paid
orders. SQL counts them by customer. The writer runs both steps in one
action, then a separate read checks the Vortex file.

This [standalone example](examples/paid-orders/repeat-buyers.py) uses named
relations and typed parameters, which require the **native Python extension
on Linux or macOS**. For SQL with the bundled CLI, see the
[file-based example](examples/paid-orders/quickstart.py).

```python
from pathlib import Path
from tempfile import TemporaryDirectory
import shardloom as sl

with TemporaryDirectory() as tmp, sl.context(transport="native") as ctx:
    orders = ctx.from_rows([
        {"customer": "Ada", "order_id": 1, "paid": True},
        {"customer": "Ada", "order_id": 2, "paid": True},
        {"customer": "Lin", "order_id": 3, "paid": True},
        {"customer": "Lin", "order_id": 4, "paid": False},
    ])
    paid = orders.filter(sl.col("paid"))
    repeat_buyers = ctx.sql(
        "SELECT customer, COUNT(*) AS purchases FROM paid "
        "GROUP BY customer HAVING COUNT(*) >= :minimum",
        relations={"paid": paid},
        parameters={"minimum": 2},
    )
    path = Path(tmp) / "repeat-buyers.vortex"
    receipt = repeat_buyers.write_vortex(path)
    if receipt.output_commit_status != "committed":
        raise RuntimeError("The Vortex file was not committed")
    reopened = ctx.read_vortex(path).collect()
    print(reopened.to_rows())
```

The result is `({'customer': 'Ada', 'purchases': 2},)`. Lin has only one
paid order. Change `minimum` to `1` to include both customers. The name
`paid` is local to the statement. There is no intermediate file or Python
row conversion between the filter and the aggregation.

## New in 1.4.0

| Task | How it works |
| --- | --- |
| Start a local session | `sl.context()` lets Rust choose missing memory and parallelism limits when execution starts. [Set either or both](docs/reference/python-api-migration.md#local-resource-selection) to control the allocation. |
| Inspect a native plan | `frame.explain(check=True)` lists bound inputs without opening data files. `frame.route(check=True)` checks the requested action. Actual reads and resource decisions appear at execution. |
| Choose how to use Arrow IPC | `ctx.read_arrow_ipc(path)` scans lazily. `ctx.from_arrow_ipc(source)` uses PyArrow to import a reusable snapshot. After import you can close the stream or remove the original file. |
| Reuse work in joins | The planner carries column requirements through grouped inputs. Compatible references can share a Vortex read or one ordered index for two existence checks. |

[1.4.0 release notes](docs/release/v1.4.0-release-notes.md) ·
[Verified packages](docs/release/v1.4.0-publication-verification.md) ·
[Changes in 1.3.0](docs/release/v1.3.0-release-notes.md) ·
[Changes in 1.1.0](docs/release/v1.1.0-release-notes.md)

## What makes ShardLoom different

Consider a query that filters orders, ranks them by amount and returns a
long description for the top 100. An eligible plan can read the filter
and ranking fields first, retain the winning row positions, then fetch
descriptions only from regions that contain winners. If the reader can
address only whole column chunks, it may still read neighboring rows.

| Stage | What the engine can avoid | What it has to check |
| --- | --- | --- |
| Plan | Drop unused fields and answer exact counts from metadata. | Preserve filter, join, ordering and validation dependencies, even if they are absent from the output. |
| Read | Use source statistics to skip regions and reuse columns already in memory. | The file generation, row positions and requested columns must match. A partial read cannot stand in for the full source. |
| Compute | Use dictionary codes, repeated values and match positions without expanding each row. | Compare keys within the correct dictionary. Keep duplicates, nulls, numeric rules and error order intact. |
| Schedule | Size batches and limit work in flight using the remaining memory and worker allowance. | Keep reservations until the last owner releases the data. An indivisible input block can still exceed the allowance. |
| Deliver | Keep results columnar and feed multiple writers from one action. | Check each output's types, metadata limits and commit status. |

[Source-aware execution](docs/architecture/source-aware-execution-review-2026-12-13.md#what-an-ordinary-request-can-use)
connects these decisions. For eligible file operations, [FileKernel](shardloom-vortex/src/local_primitive_native_pipeline.rs)
keeps the original declaration available for column selection and ownership
checks. [Chrysalis](docs/rfcs/0045-partial-native-source-coverage.md)
tracks which retained columns cover the requested rows. Capillary work units
carry the ranges and reservations. [PulseWeave](docs/architecture/pulseweave-runtime-control.md)
can change the size and number of batches in flight. FlowInventory limits
unfinished work. ScarcityLedger compares pressure on memory, queues and
writers. EndoPulse uses a completed batch window to adjust the next one.
ProofBound checks the evidence before a policy can take effect. Reports
distinguish a suggested change from one the engine applied.

### Direct reads and reusable Vortex files

**Universal I/O applies to ordinary reads.** You can read Parquet and write
Vortex, or read Vortex and write Parquet. Choose the input and output independently.
Readers and writers handle their own format rules. The plan, operators and
memory accounting are shared.

- **Direct read.** Use `ctx.read_parquet(path)` or `ctx.read_vortex(path)`.
  The original file remains the source. There is no required conversion job.
- **Explicit preparation.** Call `ctx.prepare_vortex(source, destination)` to
  create a reusable native file. Read the destination with `ctx.read_vortex(destination)`.
  Preparing a file is separate from executing queries against it.
- **Reuse within a query or session.** A matching source can supply retained
  columns, indexes or a completed intermediate. Naming a DataFrame alone
  does not cache its result. Changed inputs invalidate reuse.

[Run the five-interface example](examples/source-interfaces/run.py) to check
the same result through DataFrames, SQL, typed relations, embedded workflows
and the CLI. It also writes two files in one action and checks each readback.

### Inputs, outputs and limits

| Data | Where to start |
| --- | --- |
| Native storage | [Vortex](https://shardloom.io/field-guide/runtime-and-io/) preserves the most type and layout information. A file written by ShardLoom remains a Vortex file. |
| Local files | [Format coverage](docs/architecture/native-universal-io-performance-coverage-2026-10-24.md) covers supported combinations of Parquet, Arrow IPC, ORC, Avro, CSV, delimited text, JSON and JSON Lines. Read and write support can differ by type. |
| Local tables | [Iceberg, Delta Lake and Hudi snapshots](docs/architecture/native-local-table-readers-2026-11-02.md) have explicit version and visibility rules. These local readers do not commit table changes. |
| Analytics | [SQL and DataFrame composition](docs/reference/connected-programming.md) covers typed parameters, joins, grouping, windows and temporal operations. |
| Application data | [Rich columns](docs/reference/rich-columns.md) include vectors, embeddings, tensors, nested values and binary objects. [Trusted batch functions](docs/reference/application-batch-functions.md) require declared schemas and an admitted runtime. |

The memory limit covers tracked engine allocations. Python, application
buffers and other process memory can add to that total. Native spill is
available for specific operators and types under an explicit policy.
[Resource examples](https://shardloom.io/field-guide/resources/) explain
how to choose limits and investigate a rejected allocation.

## Architecture

Vortex supplies columnar representations, encodings and native storage.
An operation can preserve an encoding while copying a buffer, or share a
buffer after decoding. The [execution model](https://shardloom.io/field-guide/execution-model/)
explains zero-decode and zero-copy separately. Execution reports expose
`fallback_attempted=false` and `external_engine_invoked=false` alongside
the work observed for a request.

### In the source tree after 1.4.0

The [published packages](docs/release/v1.4.0-publication-verification.md)
reflect the tagged release. Check the [phase plan](docs/architecture/phased-execution-plan.md#current-execution)
for newer source changes and remaining verification. Before switching
builds, [check which saved artifacts need rebuilding](docs/release/public-status-matrix.md#using-a-checkout-after-140).

- [Foundry transforms](docs/architecture/native-foundry-integration-2026-10-25.md)
  have local tests for file selection, staged outputs and checkpoint recovery.
  A real enrollment still needs to verify deployment and transaction readback.
- [Portable workers](docs/architecture/native-serverless-execution-2026-11-08.md)
  have local artifact and retry checks. A managed host must still establish
  remote reads, deployment and billing.
- [AI data workflows](docs/architecture/native-ai-data-workflows-2026-10-24.md)
  use shared operations for fitted features and retrieval. Local consumer
  checks cover specific packages. Scale and retrieval measurements remain open.

## Autonomous development and shared reuse

[Noetloom](https://github.com/depsilon/noetloom) adapts ShardLoom's approach to
phased development, verification and repair for use in other projects.

## Explore the field guide

| Start with | What you will find |
| --- | --- |
| [Install and run](https://shardloom.io/field-guide/start-local-proof/) | Packages, source setup, and your first local query |
| [Python and DataFrames](https://shardloom.io/field-guide/python-surface/) | Queries, preparation reuse, batch input, and results |
| [SQL](https://shardloom.io/field-guide/sql/) | Supported queries and SQL through Python or the CLI |
| [Reading and writing data](https://shardloom.io/field-guide/runtime-and-io/) | Supported operators, formats, and writers |
| [How ShardLoom executes queries](https://shardloom.io/field-guide/execution-model/) | How the engine avoids work and carries data to its next use |
| [Query walkthroughs](https://shardloom.io/field-guide/compute-flow/) | The architecture from source to result |
| [Performance and benchmarks](https://shardloom.io/field-guide/benchmark-methodology/) | Workload evidence and measurement boundaries |
| [Support and limitations](https://shardloom.io/field-guide/limitations/) | Current coverage and remaining work |

For repository work, see [contributing](CONTRIBUTING.md), [agent and development instructions](AGENTS.md),
the [phase plan](docs/architecture/phased-execution-plan.md),
the [public support matrix](docs/release/public-status-matrix.md), and the
[API index](docs/reference/shardloom-user-surface-index.md) ([machine-readable](docs/reference/shardloom-user-surface-index.json)).

## License

ShardLoom is licensed under [Apache-2.0](LICENSE). PulseWeave, capillary work units, dynamic
work shaping, and related route/evidence/certificate machinery include patent-pending designs.
This notice does not expand the project's support claims.

ShardLoom is independent of, and not endorsed by, Vortex.
