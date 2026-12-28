# Where the workers wait

Workers received the full automatic grant in **481 of 554 stages**. The
caller ran a task in 526. In 175 ordinary aggregation and join reduction
stages, workers finished their last assignments at different times.
This accounted for 566.3 ms of unused capacity at ten lanes. Those
operators can have growing group tables. Test whether a worker can take
an unstarted part of a range without copying a table or retaining an
extra one. Keep each input position and its first error in source order.

[Calls](calls.csv) · [Stages](stages.csv) · [Task intervals](tasks.csv) ·
[Handoffs](handoffs.csv) · [Exclusive caller spans](caller.csv) ·
[Identities](identity.json) · [Uninstrumented CPU check](../worker-scaling-index-admission/README.md)

## Accounting

This separate diagnostic covers 111 queries on four inputs at one, four
and automatic ten. All 1,332 results passed the same checks as the
[workload](../shared-index-admission/README.md), including the accepted
integer conversion semantics. The instrumented binary used revision
`71cb59d5108349f8df7e3d2c7c3de3b34ee3a47e` based on
`22429d7f849dfc9b9b1f393b89badff8e7ff8323`. The measurement recorded
7,702,231 spans, 1,108 nonoverlapping stages and 10,877 task intervals.
Added clocks and recording affect scheduling. Keep this trace out of
the performance decision.

The table measures unused capacity during `collect()`. Subtract process
CPU divided by the requested or available workers from elapsed time.
Sum over all calls before taking a percentage. This measures distance
from full use of the allowance. The separate worker study measures
the distance to 90% over SQL through Arrow.

| Where capacity was unused | Four, ms | Share | Automatic, ms | Share |
| --- | ---: | ---: | ---: | ---: |
| Outside the measured stages | 1,056.6 | 31.7% | 2,001.3 | 35.6% |
| Fewer lanes granted than available | 103.3 | 3.1% | 706.0 | 12.6% |
| Admitted lanes without a running task | 1,093.6 | 32.8% | 1,499.4 | 26.7% |
| Inside tasks without thread CPU | 1,082.7 | 32.5% | 1,414.5 | 25.2% |
| **Total** | **3,336.3** | | **5,621.1** | |

One-worker calls have no measured parallel stages. Auxiliary provider
work can make process CPU exceed the caller's allowance. Keep that
difference in the residual. Never clamp it or interpret it as idle time
on a specific physical core. The exclusive caller spans show where to
inspect outside-stage work. Concurrent provider work can overlap those
spans, so their sum is a different measure from unused capacity.

## When workers finish

For each thread with a task, subtract its last end time from the last
end time on any participating thread in that stage. Sum and divide by
the allowance. This interval excludes the time after the last task,
startup, gaps between tasks and lanes without assignments. It can
include time the caller used to publish results. The preceding table
credits caller CPU outside its own tasks against unfilled capacity.

| Input | Time between early and final completion at ten, ms |
| --- | ---: |
| Parquet | 294.3 |
| Direct Vortex | 415.9 |
| ORC | 209.7 |
| Arrow IPC | 309.9 |
| **All** | **1,229.7** |

At four the same calculation gives 824.6 ms. At ten, stages with one
task per participating lane account for 711.8 ms. Stages with multiple
claims account for 324.5 ms. A shorter final assignment can help only
when there is still independent work to transfer. Neither duration is
a prediction of possible savings.

## What the reader exchange did

At ten, 79 stages used the reader exchange. Helpers took 7,131 of
9,805 offers, including 6,895 transfers of an existing partial state.
A worker with no helper performs the work locally. The first recording
and immutable replay have different ownership rules. Do not infer
transfer eligibility from the filename.

| Waiting inside tasks, divided by allowance | Four, ms | Automatic, ms |
| --- | ---: | ---: |
| Reader waiting for its state back | 270.7 | 430.5 |
| Helper waiting for input | 183.7 | 311.1 |
| Sender waiting to publish ordered output | 105.3 | 102.8 |

Of the 741.6 ms across the first two rows at ten, 731.5 ms came from
77 ORC stages. Test a change to ownership where exchange is active.
Expanding the output queue does little for a reader awaiting a
reduction. Check sparse and dense filters, first use and replay,
duplicates, memory refusal, cancellation and late errors.

## Reconstructing the totals

Each call key uses input, worker setting and frozen case index.
Stage IDs are local to the call. Tasks use relative nanoseconds and
half-open source intervals. The cursor records a local batch ordinal.
For a stage, multiply elapsed time by the difference between available
and granted lanes to get ungranted lane time. Subtract all task
durations and caller CPU outside tasks from granted lane time to get
unfilled time. Subtract task CPU from task durations for the remaining
inside-task difference. The residual is the call's unused lane time
after all three stage terms. Divide lane nanoseconds by the allowance
before pooling different settings.

Handoff events can nest inside tasks. They carry count, elapsed time,
thread CPU and the sum of nonnegative per-event differences. Use the
three disjoint waits above as a subset of time inside tasks. The other
events overlap. Caller spans subtract all nested intervals on the same
thread before grouping by event. All figures retain every observation.
