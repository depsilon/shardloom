# Python API migration: context, results and discovery

This reference describes the context, result and discovery contracts in published
**v1.3.0**, introduced in v0.7.0 and retained through 1.0.0, 1.1.0, and 1.3.0. The
[publication verification](../release/v1.3.0-publication-verification.md)
records the four selected channel proofs, and the
[release notes](../release/v1.3.0-release-notes.md) describe included changes
and limits. Exact source inputs and callable signatures are recorded in the generated
[application reference](shardloom-user-surface-index.json).
The [0.7.0 release notes](../release/v0.7.0-release-notes.md) and
[1.0.0 release notes](../release/v1.0.0-release-notes.md) retain the earlier
migration history; these interfaces carry forward unchanged into v1.3.0.

## What changes

| Existing code or behavior | Current contract, introduced in 0.7.0 | Migration |
| --- | --- | --- |
| `sl.context(...)` implicitly used a CLI process | Linux/macOS native installations select in-process execution; Windows selects the CLI | Set `transport="subprocess"` to retain process isolation. Inspect `ctx.transport`. |
| Context cleanup required `ctx.client.close()` | Contexts support `close()`, `cancel()`, `closed` and `with` | Prefer `with sl.context(...) as ctx:`. Existing client cleanup still works. |
| `collect()` returned `VortexWorkflowExecutionReport` | `collect()` returns `Result`, backed by the same data owner | Use `result.schema`, `result.to_rows()` and `result.details`. The old class name is an identity alias. |
| Execution helpers could return a non-throwing error report by default | `collect()`, `run()`, count, previews, profiling and conversions raise typed execution errors by default | Code deliberately inspecting unsuccessful envelopes must pass `check=False` and inspect `is_error` before using values. |
| Native reuse was spelled `from_arrow_table(result)` | `ctx.from_result(result)` admits ShardLoom-owned data directly | Use `from_result` for results; keep `from_arrow_table` for Arrow inputs. The earlier native-result spelling still works. |
| A session's `reuse=False` closed its native client before executing | It releases prepared plans while preserving the shared owner | Existing calls now execute and remain usable. It does not enable a query-answer cache. |
| Root completion mixed application APIs and maintainer reports | Root `__all__`, `dir()` and type stubs expose the application vocabulary | Import inspection types from `shardloom.diagnostics`, and fixture/rehearsal types from `shardloom.testing`. |
| A worker startup/response failure could retry the request as a one-shot process | A submitted request is never replayed automatically | Inspect any output before retrying. For older CLI binaries, construct `ShardLoomClient(use_persistent_worker=False)` explicitly. |

## Installation and resource selection

Backend selection happens once when the context is constructed. An explicit
`transport` wins. Otherwise `binary`, `repo_root`, `SHARDLOOM_BIN` or
`SHARDLOOM_REPO_ROOT` selects a CLI installation; a native Linux/macOS package
selects `native`, and Windows selects `subprocess`. Other platforms require an
explicit supported build choice. Source builds without the native extension
must select the CLI explicitly. A selected but unavailable native extension
raises `ShardLoomInstallationError` (`SL_NATIVE_UNAVAILABLE`); it never starts
another backend after failure.

The low-level `ShardLoomClient()` retains its CLI default for integrations that
already choose that boundary. `shardloom.native.Session` remains the direct
typed native embedding interface. Neither is needed for ordinary native
performance through a context.

## Local resource selection

With the published 1.3.0 package, set memory and `max_parallelism` together.
In current source builds, local SQL and DataFrame queries can use
`ctx = sl.context()`. A call such as `ctx.sql("SELECT 7 AS id").collect()`
resolves missing values at execution. Creating a lazy plan or importing
ShardLoom does not sample the machine.

- Use `sl.context(max_parallelism=2)` to cap execution lanes and let the engine
  size memory. Use `sl.context(memory_bytes=256 << 20)` to do the reverse.
- Set both values for a reproducible allocation. Each call can override a
  configured field independently. Use either whole GiB (`memory_gb`) or exact
  bytes (`memory_bytes`) for memory.
- The shared Rust runtime budgets half of available physical memory, bounded
  by total memory and reported Linux control-group headroom before halving.
  It uses the process's available parallelism, or one lane if unknown. If a
  usable memory estimate is unavailable, supply an explicit memory budget.
- Deployment ceilings reduce automatic values. An explicit value above a
  ceiling fails before source access. The report identifies each automatic
  field by its `automatic` origin. The budget covers tracked engine memory.
  Python objects, other processes and some provider allocations are separate.

Explicit environment loading, platform allocations and the low-level
`ExecutionResources` constructor still need both values. The same local
sizing applies to the CLI and native embedding. Spill still requires
explicit authorization.

## Data and materialization

SQL and DataFrame collection use the shared native plan/provider boundary.
Building a fluent file plan does not execute a producer. Input admission such
as `from_rows` can validate and allocate the source; `schema`/explain operations
retain their documented metadata-access contracts.

Prepared native file bindings preserve source generation identity. If a bound
file changes, existing plans reject the changed generation instead of returning
stale data or retrying silently. Prepare the changed input to a new destination
with `ctx.prepare_vortex(source, new_target)`, then use `ctx.read_vortex(new_target)`.
This preserves an existing prepared artifact; completed results from the earlier
generation remain valid.

`Result.schema` is the ordered exact schema, including empty results.
Native collection retains the actual result owner and resource credits.
`to_rows()` explicitly allocates logical Python values outside the engine's
retained allocation. `to_arrow()`, `to_pandas()` and `to_numpy()` remain optional
conversion boundaries; none reruns the query. Existing `python_objects`,
`result_schema`, `result_rows`, certificates and evidence fields remain
available. `details` is the typed `OutputEnvelope` from this execution.

`from_result` recognizes trusted native results and batches without compulsory
rows, JSON or Arrow export. It preserves the existing admission and receiving
resource-accounting rules; cross-owner admission can copy. Moving a process
result uses an explicit typed Python payload under the process input bounds.
It does not share buffers across processes. The
[executable lifecycle example](../../examples/paid-orders/context-result.py)
returns IDs 1 and 3 after both owning contexts have closed.

Collection is a bounded complete-result operation, not an arbitrary-sized
Python list. The existing small computed-result boundary is 65,536 rows and
8 MiB; native owned columnar inputs/results retain their separately admitted
delivery paths. Use `iter_batches()` or a writer when the plan requires larger
delivery. Native and process batches expose `schema`, `to_rows()` and explicit
optional conversions through their existing provider-specific classes.
Process rows are framed and serialized, not zero-copy.
Process batch pipes still require POSIX. Windows uses bounded collection and
writers; cross-platform batch delivery remains with the existing PERF-10
interface and PERF-11 lifecycle owners.

Use a context manager for batch consumption that may stop early. Yielded
batches are provisional: only full drain and the iterator's final `report`
establish success. Late producer errors remain errors even if earlier batches
were valid. Explicit iterator `close()` stops demand; cancellation raises a
typed cancellation error on the next demand and then terminates the iterator.
Already delivered owners remain valid.

`run()` executes once and returns its transport-level receipt; use `collect()`
for data. `profile()` executes the existing bounded sample and summarizes it
in Python; it is not side-effect-free plan inspection. `explain`, `route` and
capability methods remain the explicitly named inspection/reporting surfaces.
They do not pretend that a query ran.

Writes keep the existing plan and writer contracts. The `Result` write receipt
reports actual publication; it is not collected data and cannot be passed to
`from_result`. Use a new destination. Existing nested-format fidelity,
non-overwrite restrictions and multi-destination failure semantics still apply.
No multi-file atomic publication guarantee is introduced.

### Arrow inputs in the development tree

Use `ctx.read_arrow_ipc(path)` to plan a lazy file scan. Use
`ctx.from_arrow_ipc(source)` to take a reusable snapshot of a file, stream or
buffer. Install PyArrow for this import. A caller-owned stream stays open.
Once import succeeds you can close it or remove the file.

Native transport admits the receiver before opening the stream. It copies
decoded batches into the same native owner as `from_arrow_table`. This keeps
declared widths, nested fields and the schema of an empty input. For IPC,
`schema=` may reorder matching names and request checked type conversion.
Only changed columns cross the bounded Python value conversion. An unsupported
type or an invalid later batch fails the import.

Process transport uses the existing bounded row declaration for both inputs.
It takes the types from the supplied Arrow schema before converting values.
The limits of 65,536 rows and 8 MiB per declaration still apply. The producer
and PyArrow decoding allocations are outside the native memory grant. These
source changes are separate from the published 1.3.0 package.

## Shared lifetime and errors

`ctx.session()` shares the context's client, resource policy and lifecycle.
Closing either facade revokes future work from both, including plans already
constructed from that owner. Use a new context for an independent lifetime.
`SessionSqlResult` is a compatibility subclass of `Result` that preserves
session reuse fields and delegates to the same completed report; it does not
execute or materialize again. It is not a separate execution engine.
Session `to_python_objects()` now restores logical values consistently with
ordinary result conversion; callers needing the wire representation can use
`result.result_rows` explicitly.

`cancel()` interrupts current work and allows subsequent operations on the
still-open context. Native cancellation is cooperative. Process cancellation
terminates the active process, so staged cleanup and output publication may be
uncertain; the diagnostic says so. `close()` also revokes future work.
Completed retained results stay usable after either action.

Engine, resource, installation, lifecycle, protocol and timeout errors share
`ShardLoomError` and expose `diagnostics`. Existing catches for
`ShardLoomCommandError`, `RuntimeError`, `ImportError`, resource `ValueError`,
`TimeoutError` and `subprocess.TimeoutExpired` remain valid for their respective
error classes. Closed work raises `ShardLoomClosedError` (`SL_CONTEXT_CLOSED`).
Caller-provided producer exceptions keep their original type and traceback;
ordinary Python argument mistakes remain `TypeError`/`ValueError`.

## Discovery and compatibility window

The single lazy export authority is `python/src/shardloom/_exports.py`.
Named imports of previously working root exports continue through a lazy
compatibility lookup; wildcard imports and IDE completion are intentionally
curated. New code should use the documented namespaces. Type stubs precisely
describe those namespaces; legacy root lookup has type `Any` instead of
republishing every maintainer name into application completion.

The legacy result alias and named root lookup remain for the next minor
release cycle. Removal requires a later announced compatibility change and
cannot occur in a patch release. Both remain available in v1.3.0; no removal
version is scheduled. The repository uses the canonical result name;
compatibility tests explicitly exercise the aliases.

CLI command names and JSON envelopes remain compatible. `shardloom help`
foregrounds application commands. Use `command-metadata --audience application`
or `--audience maintainer` to filter discovery; unfiltered metadata still returns
the complete registry. `command-metadata --completion bash`, `zsh` or `fish`
generates static completion from that authority. Help and completion do not
execute datasets or advertise maintainer fixtures as a faster engine.
