# Selected compressed text

[Verified clocks](timings.md) · [Per-case observations](cases.csv) ·
[Identities and decision](environment.json) ·
[Replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

One pass per input on `ecf43df7232f18979381706c7d225f59799ec856`.
The [held-input build](../held-owners/README.md) remains the reference.
The [connected-products trial](../connected-products/README.md) supplies
the preceding complete four-input comparison. The statements, memory
budgets, four workers and five-second limit are unchanged.

**Drop this trial.** All 111 Parquet calls passed, but SQL through Arrow
rose from 18.993151 s to 20.175788 s. ORC and Arrow IPC also passed 111.
Direct Vortex passed 110. TPC-H Q21 timed out, so no full Vortex timing
is available. Keep the timeout even if a subsequent change fixes it.

On direct Vortex, Q13 engine time fell from 2.5007 s to 0.9455 s.
The retained owner can reuse compressed text metadata to check and
write only the matched values. This is a reason to test that mechanism
in a different integration. A single passing case cannot qualify the
complete trial, and a timeout has no measured engine clock. Q21 also
rose on every input that finished it. Its integer projections repeatedly
visit the same physical batches.
