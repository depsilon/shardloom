# Where first use costs time

The existing Rust relation and session can express the three entry-point
examples. Keep the familiar Python interface. The large opportunity is
reducing what a simple request must load, define and convert along the way.
A second implementation of DataFrame execution would leave most of this cost
in place.

## How often setup matters

On the [profiled build](../row-delivery.md) the 489 original workflows
took 27.983679 s, including 11.556064 s in setup (41.3%). DataFrame
accounts for 11.311072 s of setup (97.9%). The rest was Python SQL
(21 requests, 0.152282 s), CLI SQL (3, 0.071769 s), typed relations
(3, 0.018410 s) and embedded workflows (3, 0.002531 s).
These are separate fresh workers. A service with one long-lived session
does not pay first use on each query.

| DataFrame size | Count | Setup s | Median ms | Workflow share |
| --- | ---: | ---: | ---: | ---: |
| small | 141 | 3.478400 | 24.443 | 76.3% |
| shuffled | 141 | 3.476867 | 24.452 | 64.2% |
| million | 141 | 3.475162 | 24.415 | 29.0% |
| scale | 36 | 0.880643 | 24.398 | 16.3% |

There are 4,097, 100,003, one million and five million fact rows in
the four profiles respectively. The mix of queries differs at scale.
The medians are almost constant while the workflow shares differ markedly.
This argues for tackling startup for interactive use and keeping a separate
large-input execution queue.

## Which work is inside the setup clock

Everything below is a separate instrumented diagnostic on the retained
source. The 42 DataFrame observations per mode cover six shapes on
Parquet at four sizes and three small shapes on each of six other inputs.
The same worker code has imported the package root, result schema helper
and their dependencies and loaded the native extension before setup starts.
Both modes disable bytecode writes. The checkout has no package bytecode.
The installed wheel has bytecode for the same 91 Python files.
The following are arithmetic means in milliseconds per request.

| Setup | Source ms | Share | Wheel ms | Share |
| --- | ---: | ---: | ---: | ---: |
| Compile source | 19.372 | 79.4% | 0.000 | 0.0% |
| Generate dataclass methods | 2.601 | 10.7% | 2.620 | 46.6% |
| Other dataclass work | 0.806 | 3.3% | 0.748 | 13.3% |
| Read and load code | 0.408 | 1.7% | 1.127 | 20.0% |
| Module bodies, exports and dependencies | 0.878 | 3.6% | 0.830 | 14.8% |
| Client, source, resources and schema | 0.085 | 0.3% | 0.079 | 1.4% |
| Adapter, frame and SQL fragments | 0.183 | 0.8% | 0.168 | 3.0% |
| Observer and uncovered | 0.057 | 0.2% | 0.051 | 0.9% |
| Total | 24.390 | 100% | 5.624 | 100% |

All 42 wheel setup observations were faster. On the checkout,
`query.py` alone averaged 10.534 ms in the compiler. Other compilation
included `client.py` (2.660), `_native_backend.py` (1.772) and
`functions.py` (1.284 averaged over all 42). These are parts of the
19.372 ms. The wheel still spent 3.368 ms building dataclasses, 59.9%
of its setup. Generating their methods happens when Python runs the
class decorators, even with bytecode.

The comparison describes an installation and import state. It does
not establish a product improvement, a new score or a correction to
subtract from the 489. Keep the scored checkout and its dependencies
fixed when testing a change. A compiled extension, the rest of Python
startup, a cold filesystem and the `collect()` clock are separate issues.

The three small Parquet controls per adapter clarify what each time includes.

| Adapter setup, mean ms | Checkout | Wheel |
| --- | ---: | ---: |
| CLI SQL | 23.548 | 5.181 |
| Python SQL via native session | 6.095 | 2.298 |
| Typed relation | 6.068 | 2.157 |
| Embedded workflow | 0.788 | 0.808 |

These declarations do different amounts of planning. In particular, the
CLI launches the child during collection. The direct session SQL adapter
does not price the high-level `sl.sql` convenience function. The next
two sections distinguish these boundaries.

## What has to happen again

The first pre-call interval starts when the adapter finishes its
declaration. It ends at entry to the native `Plan.collect`. It is already
part of public `collect()`. The remaining columns are declaration-only
checks **after** consumption, in the same process. Recreate a client and
frame, acquire its backend and bind. Then declare another frame on that
client, bind and check the cached plan on that same frame. No second
query runs. Values are means in ms across the same 42 requests.

| Mode | First pre-call | New client + frame | New backend | New bind | Same client frame | Same client bind | Cached bind |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| source | 5.197 | 0.136 | 0.291 | 0.299 | 0.097 | 0.255 | 0.003 |
| wheel | 1.948 | 0.138 | 0.291 | 0.301 | 0.099 | 0.252 | 0.003 |

Of the first 5.197 / 1.948 ms, code, modules and class initialization
accounted for 3.903 / 0.747 ms. Backend setup took 0.600 / 0.556 ms.
Binding, SQL fragments, native typed and SQL declarations and the action
check took 0.639 / 0.595 ms. The balance includes schema and resource
handling, instrumentation and uncovered time.

In each mode the 42 first bindings made 98 typed and 42 SQL declarations,
42 action checks and exactly 42 native collections. There were 120
tokenizer calls in setup and 1,344 more in binding. Each join accounted
for 12 and 84 respectively. A window used 28 in binding and top-K used
none. A fresh frame in an existing client repeated the binding tokenization.
On the wheel, SQL fragment work was 0.180 ms of the 0.252 ms mean bind.
That is material to repeated declarations but small relative to first use.
The [single-pass tokenizer trial](../request-binding/README.md) did not
improve the complete decision cohort.

### When a typed declaration helps

The installed wheel on `6094f36f3` gives a useful control. Top-K already
lowers its sort, limit and projection using typed operations. Its binding
needs no SQL fragment processing. For joins and windows, rendering and
validating SQL fragments consumes most of a new binding on an existing
client. The SQL column is part of bind. Tokenizations count calls during
binding only. The cached column reuses exactly the same declaration.

| Wheel, reused client | Count | Frame ms | Bind ms | SQL fragments ms | Share of bind | Tokenizations | Cached bind ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| join | 10 | 0.171 | 0.461 | 0.339 | 73.4% | 84 | 0.003 |
| top_k | 10 | 0.072 | 0.032 | 0.000 | 0.0% | 0 | 0.003 |
| window | 10 | 0.089 | 0.387 | 0.311 | 80.3% | 28 | 0.003 |
| scan_sum | 4 | 0.056 | 0.130 | 0.079 | 60.5% | 14 | 0.003 |
| selective_filter | 4 | 0.072 | 0.140 | 0.085 | 60.8% | 14 | 0.003 |
| high_cardinality_group | 4 | 0.080 | 0.175 | 0.108 | 61.5% | 28 | 0.003 |

Joins and windows account for 6.495 of 7.581 ms in SQL fragment work across
the 42 bindings (85.7%). They comprise 20 of the 42 observations. These are
diagnostic totals for the selected mixture. They do not estimate the fraction
of time spent on binding across the full series. In particular the join
figure of 0.339 ms describes work exposed to an optimization. It is much
smaller than the 24.390 ms first-use source setup.

Keep the [public DataFrame builder](../../../../../python/src/shardloom/query.py)
on one [binding path](../../../../../python/src/shardloom/_connected.py).
The [Rust relation](../../../../../shardloom-python/src/relation.rs) can
already represent joins and windows. Test typed composition when the
caller supplies keys, sides, aliases and output columns explicitly.
Left and right wildcards, ambiguous names and raw SQL expressions must
retain their existing resolution and errors. Compare output, grants,
source demand, cancellation and error timing across SQL, DataFrame
and typed calls. The [next trial](../thin-declarations/README.md)
addresses loading common and optional owners before changing the binder.

## First use from an application

The wheel examples start immediately before `import shardloom`, with
no benchmark modules imported. They use the same three small Parquet
tasks (scan plus sum, join plus grouping and top-K), each once in a new
interpreter for each entry. The two native cases use the existing Python
bindings to Rust. All eight produce the same full typed answers for each task.
Values are means in ms. The final column measures a fresh declaration
on the same client **after** consumption and lies outside the total.

| Entry | Import | Owner | Declare | Deferred | Before call | Native call | After call | Through delivery | New declaration + bind |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| top-df | 1.592 | 0.001 | 17.431 | 4.091 | 23.114 | 3.725 | 0.442 | 27.282 | 0.334 |
| context-df | 1.578 | 21.802 | 0.525 | 2.896 | 26.801 | 1.988 | 0.283 | 29.072 | 0.360 |
| session-df | 1.578 | 21.805 | 0.546 | 2.866 | 26.794 | 1.990 | 0.288 | 29.073 | 0.379 |
| top-sql | 1.587 | 0.001 | 19.707 | 0.057 | 21.352 | 2.388 | 0.304 | 24.044 | 0.078 |
| context-sql | 1.616 | 21.987 | 2.250 | 0.056 | 25.910 | 2.034 | 0.290 | 28.234 | 0.087 |
| session-sql | 1.587 | 21.951 | 2.223 | 0.054 | 25.815 | 2.027 | 0.292 | 28.133 | 0.095 |
| native-typed | 1.585 | 2.437 | 0.069 | 0.000 | 4.092 | 1.711 | 10.783 | 16.585 | 0.020 |
| native-sql | 1.582 | 2.422 | 0.165 | 0.000 | 4.169 | 1.580 | 10.753 | 16.502 | 0.053 |

Owner is explicit context or session construction. At the top level the
client is created during declaration. Deferred work runs between the end
of declaration and the native call. Before call sums the first four
columns. Native call includes execution and binding-layer work, and
excludes the post-call result wrapper and explicit consumption. It cannot
replace engine execution time. Through delivery adds the native call
and all post-call work to the before-call interval. Close, hash comparison
and starting Python are outside. Rounding can leave differences of 0.001 ms.

* The context DataFrame took 26.801 ms before the call. Exclusive costs
  included dependencies (12.447 ms, including 1.789 ms in `_hashlib`),
  dataclasses (6.923), code reads and loading (2.194), module bodies
  (2.175) and extension loading and initialization (1.990).
* Native typed reached the call in 4.092 ms. To get equivalent typed
  values the example then imported the schema helper, used
  `row_export(temporal_objects=False)` and read report fields.
  Its delivery included 7.941 ms of dependencies. High-level calls
  already had those owners loaded and used `schema`, `to_rows()`
  and the public envelope. The context to native difference shrinks
  from 22.709 ms before collection to 12.487 ms through delivery.
  Their public contracts and order of work differ. Treat neither
  difference as achievable savings.
* A separate set of six declaration-only examples includes the first
  standalone wheel extension load of **577.741 ms** for scan plus sum.
  The dynamic extension loader accounted for 577.046 ms. Join and top-K
  observed 2.139 and 2.104 ms. All six bindings matched the corresponding
  source references and declaration fields. These examples did not
  execute. Keep this event visible separately from the 24 application
  calls and from the earlier CLI request 795. The cause is unresolved.

## Development order

1. Cut optional imports and eager class construction on common paths.
   Test top-level, context and session through explicit delivery, direct
   imports, error handling, static exports and pickling. Avoid paying
   for workflow maintenance or report types on a plain read. Check both
   source volume and initialized classes with the precompiled package.
2. Keep expression construction and method chaining familiar. Give the
   existing Rust binder complete typed operations when the caller
   already knows their identities. Preserve SQL validation, action
   checks, alias order, diagnostics, cancellation and source lifetimes.
   Require fewer actual conversions on joins and windows and unchanged
   typed and SQL answers. Reject any parallel execution path.
3. Follow the same schema and report owners through result consumption.
   Avoid moving the dependency cost into export. Keep Vortex-native
   source facts and encoded values under the shared Rust plan. File
   reads and pruning are outside this declaration diagnosis.
4. Retain the uninstrumented workflow and native references. For
   reused clients also check new frames separately from a cached
   declaration. A cached plan must never imply a cached answer.

## Audit

Run from the repository root with no query execution.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/setup-profile/verify_profile.py
python3 -IB -m unittest discover -s python/tests -p test_query_surface_first_use.py -v
```

The [verifier](verify_profile.py) checks [138 records](requests.csv)
against the retained packet identities and checks [444 sets of exclusive
costs](components.csv). Fields through `unobserved` after `ns` sum to
the interval. Later columns isolate subsets of those costs and call
counts. Missing clocks are empty. The observer records nested module loads,
compilation, dataclass decorators and method builders, marked Python
functions and the outer native calls. Assign each nanosecond once to
the innermost active interval. Reject crossing spans and retain the
uncovered remainder. Hook cost can also affect the measured work.
These diagnostic observations are single samples with no statistical
speed claim.

The first schedule alternated source and wheel order for each pair.
Its 108 executed controls use the retained requests and receipts from
`6094f36f3`, including both direct and prepared Vortex. The second
schedule adds the 24 application calls. Both ran sequentially on an Apple
M5, 16 GiB, arm64 macOS 27.2.1, CPython 3.13.13 in isolated mode with
two workers, a 2 GiB grant and a 120 s timeout. No comparison engine
ran. The same native binaries were used in both modes. All 132 answers,
schemas and no-fallback checks passed. The two design SHA-256 digests are
`6431b265d167418195e85346f31e4cc2199a4fae6122e57c42edf2a89c680a08`
and `60b825d44ec959dea0f255457526f0ea6bdd7efd52ba336513dcfd1cb69d7bf5`.
The portable records support offline reconciliation. Rechecking raw
intervals, environment, complete answers or resource receipts requires
the sealed local traces. No timers were added to the scored runner.
