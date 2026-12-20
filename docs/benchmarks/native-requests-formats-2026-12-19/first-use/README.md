# Checking declarations before execution

This check compares the local Python changes with `f891ca925`. It starts
no native session, opens no dataset and takes no timings. The [first-use
driver](verify_declarations.py) loads the same schema reader as the
[public adapter](../../../../benchmarks/traditional_analytics/query_surface/adapters.py)
and constructs a Parquet scan, a Vortex scan, a filter, a projection, an
ordering, a limit and a join. It then constructs a context on the same
client. The second row includes the first. The import counts are specific
to these operations and CPython 3.13.13.

| Stage | Modules before | Modules after | Unique dataclasses before | Unique dataclasses after | Source bytes before | Source bytes after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Through the join declaration | 24 | 23 | 40 | 25 | 485,070 | 440,017 |
| Including context construction | 31 | 29 | 45 | 30 | 704,619 | 629,067 |

Source bytes sum the sizes of the imported ShardLoom Python files.
They do not measure physical reads, interpreter work or elapsed time.
A dataclass exposed under multiple names counts once.

## What changes on a longer plan

Append 64 filters to a scan and retain each allocation until the end
of the check. With a memory-only request, a complete allocation or a
complete allocation with ceilings, the result was the same in each case.

| Work during the 64 appends | Before | After |
| --- | ---: | ---: |
| Calls to `query.merge_resource_limits` | 384 | 64 |
| Arguments to those calls, including absent limits | 2,592 | 192 |
| Distinct allocation objects on the 64 resulting frames | 64 | 1 |

The counter covers calls from the declaration module. It excludes
validation inside the resolver and Rust admission. The immutable tuple
of operations is still extended on each append. Only the walk over
previously admitted ceilings is removed. An override, a partial request
that becomes complete or a tighter ceiling can require a new allocation.

## Compare what reaches the binder

The driver checks all 49 small-profile declarations on seven inputs,
using placeholder paths. It covers 329 DataFrame plans and 14 SQL
statements with their input declarations. Each DataFrame snapshot includes
its operations, typed children, summary, declared sources and resource
values. The script excludes the client and per-process plan lock and
renumbers opaque relation IDs by first occurrence. It retains repeated
references, literal values, field order and nested argument types.

The combined SHA-256 on each side is
`29cf595342d375bba840434ec6a4deef6eebceb2edc596151607a783c67e694a`.
This is a declaration check. It cannot certify physical reads, native
execution, result equivalence or a workflow improvement.

Run each checkout in a fresh interpreter. The driver belongs to this
revision and accepts a path to another checkout.

```sh
driver=docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_declarations.py
python3 -IB "$driver" --root "$parent_checkout"
python3 -IB "$driver" --root "$PWD"
```

The [composition tests](../../../../python/tests/test_workflow_resource_composition.py)
also cover sources supplied in a one-shot grouping set, overridden window
keys, source-free scalars, duplicate references, mutable sequences and
invalid limits. The [native test](../../../../python/tests/test_connected_programming.py)
rejects a window with an active restricted input. Replacing that key lets
the frame run with the receiving context's allocation. The
[installed IPC checks](../../../../python/tests/test_native_arrow_ipc_binding.py)
require each input to create only its returned frame.

Apply the [workflow rule](../../../skills/benchmarking.md#python-setup-on-the-frozen-request-series)
separately before making a speed decision. Keep the native references
unchanged. The [Avro comparison](../avro-blocks/README.md) remains the
last measured column update.
