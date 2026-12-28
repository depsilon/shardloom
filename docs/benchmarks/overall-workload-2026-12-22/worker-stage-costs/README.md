# Where the shared workers spend time

This is a diagnostic on the [retained ordering build](../shared-order-ranges/README.md).
Use the [unmodified CPU check](../worker-scaling-order-ranges/README.md)
for utilization. The separate trace adds clocks and changes the cost of
small tasks. It does not select a winner or replace any trial.

All 1,332 answers passed. Each combination of one, four and automatic
workers with Parquet, direct Vortex, ORC and Arrow IPC ran the same 111
requests once. Automatic had ten workers available. The trace recorded
10,356,386 events, 1,146 stages and 11,409 tasks. A call can execute
multiple stages or none.

## Where to start

- **Grouped scans and joins.** Of the automatic stages, 148 grouped
  reductions assigned one task to every admitted lane. The time from each
  task's finish to the last finish summed to 501.9 ms after division by
  ten. Of that, 227.4 ms came from 49 reductions consuming joins and
  274.5 ms from 99 grouped scans. At four workers the same classification
  found 155 stages and 179.8 ms. Check redistribution under a fixed live
  group budget. A caller can already be merging during this interval.
  This measure of uneven completion overlaps other work.
- **Join preparation.** Outside the worker stages the automatic caller
  spent 92.7 ms building run directories, 52.3 ms on positions, 5.7 ms on
  marks, 1.3 ms sealing indexes and 0.5 ms on Bloom filters. The recorded
  probe work took 123.9 ms. These are exclusive caller spans on the four
  inputs. An omitted span is not proof that a step was free.
- **Ownership at one worker.** Blocking Vortex jobs used 977.8 ms of
  the 1,745.4 ms of process CPU beyond caller CPU during collection.
  The file read used 298.9 ms of the 977.8 ms. Across 140,525 jobs the
  peak number of simultaneous jobs in each request never exceeded one.
  Peak concurrency was four under the four-worker grant and ten on
  automatic. A provider thread can overlap the caller. The job count
  does not bound total process CPU or identify the remaining work.

## Accounting for unused capacity

Times below are milliseconds of lane time divided by the full request
limit. The scope is collection, excluding declaration and Arrow export.
The SQL-through-Arrow clock stays in the per-call data. Rounding is
independent per cell.

| Worker setting | Below request limit | Within grant but unoccupied | Task time off CPU | Remainder | Total |
| --- | ---: | ---: | ---: | ---: | ---: |
| Four | 103.4 | 1,182.0 | 1,446.7 | 881.2 | 3,613.3 |
| Automatic | 744.6 | 1,479.1 | 1,670.5 | 1,590.7 | 5,484.9 |

For each call multiply collection time by the request limit and subtract
process CPU. For each stage compute the three terms below in lane
nanoseconds and sum them over the call.

1. Multiply stage duration by the difference between requested and
   admitted lanes.
2. Multiply stage duration by admitted lanes. Subtract task durations
   and caller CPU outside tasks in the stage.
3. Subtract task thread CPU from task durations. This term includes
   waiting, preemption and instrumentation effects.

The remainder reconciles these terms to the process clock. It includes
execution outside timed stages and offsets for provider CPU that ran
concurrently. It can be negative. Handoffs, finish gaps and individual
operations explain parts of these terms and must not be added to them.
The table cannot predict elapsed savings from adding a worker.

## Reconstruct the measurements

[Identity](identity.json) records the instrumented and retained revisions,
binary, input, protocol and CSV hashes. File names are relative to the
replay root. The instrumented build and raw events remain separate from
the runtime. The compact records preserve the following joins.

- [Calls](calls.csv) identifies the format, mode, case index, family,
  request limit, process CPU and clocks. Join every file by `call`.
- [Stages](stages.csv), [tasks](tasks.csv) and [handoffs](handoffs.csv)
  also use `stage`. Task endpoints are relative to stage start. Thread
  zero is the caller. Unit ranges exclude the end. For the finish gap,
  filter `kind` to `single` and `scope` to paths with `grouped_reduction`.
  Subtract each task's end from the stage's latest task end, sum and
  divide by request lanes. Split the paths on `/join_reduce/`.
- [Caller work](caller.csv) gives exclusive spans outside worker stages.
  [Operations](operations.csv) separates work outside stages, the
  coordinator and pool workers. Parent and nested event counts need
  not match.
- [Blocking jobs](blocking.csv) separates provider job concurrency and
  CPU. File read CPU is contained in total auxiliary job CPU.
