# Worker activity across the complete workload

The caller ran a task in **515 of 546** automatic stages. Assigning
another permanent caller would take a lane away from computation.
The largest measured gap was time available to admitted workers with
no task running, followed by time outside the measured stages.

These diagnostics used the [shared reduction build](../shared-reduction-claims/README.md).
The instrumented build ran 111 requests on each of four inputs at
one, four and automatic ten. The verifier accepted 1,320 matching
results and checked the expected truncating cast in 12 more.
A separate stack sample used the uninstrumented build. Both studies
stay outside the [workflow decision](../README.md) and the
[CPU comparison](../worker-scaling-claims/README.md).

[Calls](calls.csv) · [Stages](stages.csv) · [Tasks](tasks.csv) ·
[Stack samples](samples.csv) · [Build and observation hashes](identity.json)

## Where the available CPU time went

This table isolates `collect()`. Its denominator is elapsed time less
process CPU time divided by the full worker allowance. Each row is an
equivalent duration at that allowance. It measures unused capacity.
A change can reduce elapsed time by less than the amount shown, and
doing less work can lower CPU use.

| Component | Four, ms | Share | Automatic ten, ms | Share |
| --- | ---: | ---: | ---: | ---: |
| Fewer lanes admitted than available | 112.1 | 2.4% | 816.1 | 10.5% |
| Admitted, outside tasks and caller CPU | 2,311.7 | 50.2% | 2,858.3 | 36.9% |
| Tasks without thread CPU | 980.9 | 21.3% | 1,873.0 | 24.2% |
| Outside the measured range stages | 1,202.4 | 26.1% | 2,198.2 | 28.4% |
| **Total** | **4,607.2** | **100%** | **7,745.6** | **100%** |

The complete trace has 9,066,106 spans, 1,092 nonoverlapping stages
and 11,177 tasks. Each stage belongs to one class. Measured channel
waits overlap the other columns. They include sending output to an
ordered consumer and handing off batches between two workers.

| Automatic stages | Stages | Caller ran a task | Unused capacity within stage, ms | Channel waits, ms |
| --- | ---: | ---: | ---: | ---: |
| One ordinary task per lane | 271 | 271 | 2,058.2 | 0.0 |
| More independent tasks than lanes | 120 | 120 | 991.0 | 0.0 |
| Paired read and reduction | 77 | 77 | 1,472.7 | 499.2 |
| Ordered stream | 64 | 37 | 939.7 | 224.1 |
| Single cursor supplying tasks | 14 | 10 | 85.9 | 0.0 |

On automatic, the ordinary one-task stages spent 412.5 ms between
their last task and stage completion. A task cannot steal merge work
that is ready only on the caller. In the paired stages, the reader
can run out of room to send work while its peer is reducing. These
are different failure modes. Preserve the result order and make
computation independent of the order in which slots become ready.

## Why elapsed time and process CPU diverge

| Instrumented `collect()`, 444 calls | One | Four | Automatic ten |
| --- | ---: | ---: | ---: |
| Elapsed, s | 73.489 | 33.343 | 24.241 |
| Process CPU, s | 74.552 | 114.942 | 164.956 |
| Instructions, billions | 1,730.9 | 1,844.7 | 1,896.2 |
| Performance cores used on average | 1.01 | 3.27 | 3.28 |
| Efficiency cores used on average | 0.00 | 0.18 | 3.53 |

The ten-worker process used 2.21 times the CPU of one worker, with
9.6% more instructions. The added CPU includes more time per instruction
on the performance cores and work on the efficiency cores. Counters
alone cannot distinguish memory contention, preemption or changes in
the instruction mix. The planning ceiling stays at ten. Narrowing the
denominator to the performance cores would hide the scheduling gap.

For the separate one-worker and automatic profiles, all 176 selected
calls passed. There were usable active engine stacks on 152 calls.
Of 38,257 samples containing engine frames and excluding known wait
leaves, 3,647 (9.5%) included a cancellation check. Group the samples
by the frame immediately before that check in [samples.csv](samples.csv).
The number of samples is too small to translate individual calls into
time savings. Keep explicit cancellation, deadlines, checks in long
collision chains and failure checks before state publication.

## Recomputing the figures

Join the tables by `call`, then `stage`. Thread zero is the caller.
Other thread identifiers are local to a process. Task unit ranges are
half-open. Paired slots can refer to the same cursor. Start and end
are relative to the stage start. The job count also includes jobs
outside range stages. For a stage of duration T, L admitted lanes,
P available lanes, D summed task durations, C summed task CPU and
A caller CPU outside tasks, the three stage contributions are
`(P − L) × T`, `L × T − D − A` and `D − C` in lane-nanoseconds.
Sum and divide by P before comparing to [calls.csv](calls.csv).

Keep the signed remainder. Helpers may use CPU during a stage outside
its timed tasks. Provider threads can also take the one-worker process
above a single core. On each parallel setting 36 calls had no recorded
range stage. The trace keeps those calls in the denominator. The
SQL-to-Arrow columns include declaration and Arrow export. The
`collect()` breakdown omits both. Extra timers affect every observation.

The CPU counters use Apple's [per-task resource accounting](https://github.com/apple-oss-distributions/xnu/blob/main/osfmk/kern/task.c#L6435)
and its [performance-core breakdown](https://github.com/apple-oss-distributions/xnu/blob/main/doc/observability/recount.md).
For this host convert user plus system ticks to nanoseconds by
multiplying by 125/3. Subtract performance ticks from total ticks to
obtain efficiency ticks. Divide summed core time by summed elapsed
time. The separately recorded process clock controls the capacity table.
