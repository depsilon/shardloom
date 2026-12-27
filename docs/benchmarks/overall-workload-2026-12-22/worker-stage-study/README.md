# Where shared workers stopped making progress

A separate instrumented run of [the ordered completion build](../worker-scaling-completion/README.md)
verified **160 of 160 answers**. Each setting covered 20 fixed requests on
each of Parquet, native Vortex, ORC and Arrow IPC. The trace contains
651,731 events, 235 nonoverlapping range stages and 1,678 tasks.
The timers changed the executable. These observations do not enter the
111-request score or replace the full-workflow CPU measurement.

[Calls](calls.csv) · [Stages](stages.csv) · [Tasks](tasks.csv) ·
[Input, build and observation hashes](identity.json)

## Accounting for unused CPU capacity

Use the process clock inside `collect()` for this diagnostic. For each
setting sum elapsed time less process CPU time divided by the full CPU
allowance. Each percentage below uses that sum as its denominator.
The times express unoccupied capacity in equivalent milliseconds at the
full allowance. They do not predict the time a change can recover.

| Contribution | Four, ms | Share | Automatic ten, ms | Share |
| --- | ---: | ---: | ---: | ---: |
| Fewer lanes admitted than available | 55.2 | 2.9% | 264.7 | 9.5% |
| Admitted capacity outside timed tasks and caller work | 657.2 | 34.9% | 771.2 | 27.6% |
| Time in tasks without thread CPU | 286.4 | 15.2% | 430.5 | 15.4% |
| Remainder outside measured range work | 883.3 | 46.9% | 1,328.3 | 47.5% |
| **Total** | **1,882.1** | **100%** | **2,794.8** | **100%** |

At ten, the spread between task completion times accounts for 492.0 ms
of capacity in stages with one ordinary task per lane. Measured channel
waits account for 291.3 ms. These figures overlap the table. Summed
caller merge work was 187.7 ms elapsed. A worker may be running while
the caller merges.

## What the trace changes

1. **Use the readers that fit.** In ORC request 105 the first reduction
   had four ranges at four workers and none at ten. The later reduction
   still had ten. The first pass had to keep a replay for the second.
   The planner priced all requested readers together and declined the
   whole stage. Subtract retained bytes once and use PulseWeave to cap
   readers before splitting the source.
2. **Expose independent work before changing queue depth.** In native
   Vortex request 101 the conditional build occupied 125.9 ms of the
   131.8 ms call at ten. Only the probe had a range stage. Check and
   count disjoint batches while preserving original positions until
   every batch is safe. A failed speculative check must leave the ordinary
   matched-row evaluation intact. This is an application of partitioning
   along an independent axis, as in
   [FlashAttention-2, section 3.2](https://arxiv.org/pdf/2307.08691).
3. **Return capacity at safe boundaries.** Among 112 automatic stages
   over 1 ms, the median ratio of maximum to median task CPU was 1.12.
   The 90th percentile was 1.47. Let available workers claim remaining
   independent units in a smaller final round. Prefer intact units while
   a full round is ready. Test the tradeoff against extra state and merges
   described in [Stream-K, section 5.2](https://arxiv.org/html/2301.03598v1).
   The [factoring rule](https://www.cs.utsa.edu/~atc/pub/C10.pdf) suggests
   an initial experiment of `ceil(remaining / (2 × lanes))` units per
   lane and round. It assumes independent iterations. Ordered output
   still needs a bounded completion window and source-order errors.
4. **Separate blocking from a lack of tasks.** Inspect the first
   consumer when senders spend time waiting. A new queued task cannot
   unblock an existing full channel. Preserve live buffer ownership,
   cancellation, deterministic errors and the configured CPU ceiling.

## Reading and checking the files

The zero-based indices in `identity.json` identify the same master
requests for both settings. The trace used one execution per combination
and no competitor reruns. The ordinary engine and CPU comparisons retain
their original binaries. The instrumented source, runner, answer checks
and raw spans are retained separately with the diagnostic.

Join the tables by `call`, then by `stage` within a call. Thread zero
is the caller. Thread identifiers are local to a process and do not
identify hardware cores. A task's start and end units are a zero-based
half-open interval. Units may be source groups, batch ordinals, ordered
pages or rows. A paired reader and consumer can have the same interval.
Begin and end times are relative to the stage start.

For a stage of duration `T` with `L` admitted lanes and `P` available
lanes, let `D` sum task durations, `C` sum their thread CPU and `A`
denote caller CPU excluding any inline tasks. The three stage components
in lane-nanoseconds are `(P − L) × T`, `L × T − D − A` and `D − C`.
Sum over stages and divide by `P` before comparing to the call table.
The residual is elapsed time outside the stages less unassigned process
CPU divided by `P`. The four components sum to `unused_ns` before
rounding. The allowance stays fixed even when fewer workers were admitted.

The residual includes provider work, helpers and measurement overhead.
Thirteen calls have negative residuals because some CPU was outside the
timed task spans while a stage was open. Keep those values signed.
Eighteen calls had no range stage. Some of those calls still ran pool
jobs. Time without thread CPU can include I/O, preemption and blocking.
Queue, channel and caller wait clocks overlap other observations. A
zero in the tail and launch columns also covers stages where task and
lane counts differ or a single cursor produced tasks incrementally.
