# Exact predicates and hidden text

[Verified clocks](timings.md) · [Per-case observations](cases.csv) ·
[Identities and decision](environment.json) ·
[Replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

Build `14e69a3e20eb522a9008d50d04d60dc30f8c87ec` used the original inputs, four
workers, memory budgets and five-second limit. This integration removed
the [sparse integer cache](../packed-bindings/README.md) and used exact
scan predicates to prove the byte domain of discarded text fields.

**Drop the performance trial.** Parquet completed all 111 calls in
21.093722 s from SQL declaration to Arrow, above the [retained
reference](../held-owners/README.md) at 18.993151 s. Direct Vortex
and ORC also verified 111 calls each. Vortex Q21 engine time was
4.0884 s. Treat that result as a lead for the next integrated join
experiment. The builds differ in more than one mechanism.

**IPC was interrupted.** An app restart stopped the fourth process after
79 recorded answers, ending at the wide 32-column scan. There is no
completion receipt or IPC total. No missing timings were estimated and
no recorded query was retried. The local incomplete record stream has
SHA-256 `d6cb34f04a89bbc176a6e2cb419f951c4a51298566294bbe0f5c93531de186fd`.
The [preceding complete run](../packed-bindings/timings.md) remains
the four-input observation.
