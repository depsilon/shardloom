# Where fresh sessions and parallel requests spend time

The [ordered grouping build](../bounded-key-sums/README.md) exposed two
questions. The original workflow regressed during setup even as native time
fell. At 5M, the long text and Top 100 requests had different worker counts.
We investigated both in separate, unscored runs. All 60 public actions and
16 traced SQL actions matched their saved answers. Six application probes
stopped at binding. No comparison engine ran.

## Fresh and repeated DataFrame declarations

The release binaries and all 113 Python source files matched between
installations. The source checkout had no bytecode. The installed wheel
had matching bytecode available for all 113 modules. Each pair ran in fresh
processes, alternating which installation went first. We disabled bytecode
writes. The adapter loads the native extension before starting its setup clock.

The following times are means in milliseconds over 18 DataFrame cases per
installation. The six Parquet shapes at small and scale sizes were a join,
Top-K, window, sum, selective filter and high-cardinality grouping. We also
used the first three at small size on IPC and prepared Vortex.

| Interval | Source | Wheel |
| --- | ---: | ---: |
| First setup through declared frame | 17.470 | 5.588 |
| From declaration to native call, inside public collect | 4.589 | 1.638 |
| New client after first use | 0.016 | 0.015 |
| Frame on the new client | 0.129 | 0.128 |
| Backend on the new client | 0.294 | 0.292 |
| First binding on the new client | 0.213 | 0.210 |
| Same frame, cached binding | 0.003 | 0.003 |
| New frame on the same client | 0.101 | 0.101 |
| Binding that new frame | 0.172 | 0.169 |

We verified the first result before constructing a new client. Repeated
declarations never executed another query. The cached binding had the same
object identity. The freshly built frame produced an independent binding with
equal declaration fields and source references.

Each installation made 42 typed plan calls and 14 SQL plan calls before the
18 first native actions. The same shape repeated on a new frame. Those calls
averaged 0.138 ms per first request on source and 0.088 ms on the wheel.
On a new frame in an existing session they averaged 0.013 ms in both modes.
For example, each join used three typed and two SQL calls for one action.
The calls may represent different plan stages. Count alone cannot prove
duplicate execution or the savings from changing the declaration protocol.

### What the adapter paid for

Time goes to the innermost active span. The rows below are selected
exclusive components of the first setup interval, in milliseconds per frame.
The [component table](components.csv) records all contributors, including
unattributed time and the cost of installing hooks.

| Component | Source | Wheel |
| --- | ---: | ---: |
| Compile ShardLoom modules from source | 12.451 | 0.000 |
| Generate dataclass methods | 2.397 | 2.468 |
| Other dataclass processing | 0.750 | 0.737 |
| Other module execution | 0.878 | 0.860 |
| Load code outside file reads and compilation | 0.053 | 0.598 |
| Read bytecode | 0.000 | 0.281 |
| Dependencies | 0.230 | 0.230 |
| Adapter functions | 0.153 | 0.174 |

Compilation accounted for 71.3% of source setup and another 2.843 ms
before the native action inside collection. Dataclass construction accounted
for 57.4% of installed setup. Reduce the code and class definitions that a
new client must load. Preserve class identity, help, typing and serialization
when moving optional features. Measure setup and collection together so that
moving imports across the timer cannot qualify as a gain.

The compared public entry points use different declaration boundaries.
These means use only the same three small Parquet queries on every surface.

| Surface | Source setup ms | Wheel setup ms | Source before native call ms | Wheel before native call ms |
| --- | ---: | ---: | ---: | ---: |
| DataFrame | 18.006 | 5.739 | 4.728 | 1.397 |
| CLI SQL | 15.434 | 4.719 | unavailable | unavailable |
| Python SQL | 5.143 | 2.498 | 0.002 | 0.002 |
| Typed relation | 4.929 | 2.388 | 0.002 | 0.002 |
| Embedded workflow | 0.818 | 0.840 | 0.002 | 0.002 |

The CLI child does not expose a Python plan boundary. Three separate
application examples per installation started before importing ShardLoom.
The native module load on the installed scan took **533.309 ms**, versus
1.991 and 2.016 ms on the other two installed probes. Source loads took
2.265, 2.244 and 3.071 ms. We retained this outlier without assigning a
cause or applying it to ordinary per-request costs.

## Where the caller and workers spend time

A local instrumented child of the same grouping build ran eight Parquet
queries in their original relative order at each size, one registered
context per size, four requested workers and 2 GiB. The other five
requests were omitted, so preceding cache contents may differ from the
[scored run](../bounded-key-sums/scale.json). Each query completed one
observed range phase. All numeric columns below are milliseconds.

| Query | 1M engine | 5M engine | 5M caller range work | Receive | Consume | Join workers | Merge |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Scan and sum | 5.458 | 10.930 | 10.628 | 0 | 0 | 0.062 | 0.011 |
| Low-cardinality group | 7.230 | 26.530 | 25.871 | 0 | 0 | 0.414 | 0.029 |
| High-cardinality group | 15.579 | 37.668 | 29.296 | 0 | 0 | 0.648 | 3.727 |
| Two-key group | 20.488 | 59.207 | 40.073 | 0 | 0 | 0.002 | 10.527 |
| String DISTINCT | 17.477 | 78.118 | 74.317 | 0 | 0 | 2.075 | 0.240 |
| Top 100 | 26.568 | 108.421 | 0 | 8.024 | 100.174 | 0.007 | 0.010 |
| Prefix filter | 18.919 | 124.953 | 115.521 | 0 | 0 | 9.198 | 0.013 |
| Inner join | 9.186 | 73.574 | 0 | 70.019 | 3.090 | 0.004 | 0.013 |

The five caller columns are disjoint within the observed phase. They omit
work outside it and uninstrumented bookkeeping. Receive includes time awaiting
the next ordered batch and closing the stream. Consume includes the complete
downstream callback. Join workers waits for a task to return. It is unrelated
to relational join semantics. Lane execution, sends and queue observations
overlap these clocks. Adding them would double count work.

* **Top 100** spent 92.4% of 5M engine time consuming 620 batches on the
  caller. Sends across producers took 219.215 ms in aggregate, including
  blocking. Test retaining a bounded set of local winners before ordered
  delivery. Preserve global tie order, validation of losing rows and credits.
* **Inner join** spent 95.2% awaiting ordered delivery. Producer sends also
  occupied 68.896 ms across workers. Check skew, order dependencies and
  work before handoff. This trace alone cannot isolate storage latency.
* **Prefix filtering and DISTINCT** used four lanes with the caller doing
  range work. The filter's shortest and longest ranges took 115.521 and
  124.710 ms. Investigate encoded evaluation and selection before adding
  workers. Two-key group merging alone took 10.527 ms.
* **Queue and memory** showed no completed capacity or worker-limit waits
  in any of the 16 phases. Combined enqueue observations were 15.254
  microseconds. The highest observed reservation was 51.92 MiB. This is a
  session high-water mark. The separate optional column coverage budget
  still tops out at 32 MiB. Empty-queue deltas can include earlier idle
  time, and asynchronous task accounting can cross the snapshot boundary.
  These observations do not justify raising a general PulseWeave grant.

## Evidence and limitations

[Study identities](study.json) bind the originals, observation scripts,
instrumentation diff, completions and compact files. [Setup spans](stages.csv)
join to [answer and binding digests](answers.csv) on order. Each stage
partitions its own time. Collection contains pre, call and post, and
recreate contains new client and new frame. Never sum those parent intervals
with their children. The [range observations](ranges.csv) and [phase
counters](phases.csv) join by size and query. The original raw observations
and local diagnostic build are separate from production instrumentation.

The verifier checks the compact tables, their links to the original
requests and reference answers, interval conservation and worker bounds.
The measurements include observer overhead and one observation per case.
They locate work and cannot establish a speedup. To verify without execution,
run this from the repository root.

```sh
python3 -IB docs/benchmarks/parquet-arrow-2026-12-21/shared-costs/verify.py
```
