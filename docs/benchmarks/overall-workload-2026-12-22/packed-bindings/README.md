# Sparse integer bindings across retained batches

[Verified clocks](timings.md) · [Per-case observations](cases.csv) ·
[Identities and decision](environment.json) ·
[Replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

One pass per input on `16a60cc58456ead438efbe7fa6e00a23cf7fd1ef`.
The [selected-text build](../selected-text/README.md) added a way to
reuse compressed text metadata. This trial also reused checked bindings for
sparse integer probes, including patched dictionaries. The four inputs
used identical query and worker policies. The original five-second limit
remained in effect.

**Drop the integer cache.** All 444 answers verified. The full Parquet
workflow took 19.909952 s against the [retained parent](../held-owners/README.md)
at 18.993151 s. No partial comparison to the earlier timeout changes that
decision. On direct Vortex, Q13 engine time was 0.991256 s and Q21 was
4.736667 s. Both were close to their respective observations on the last
build where that query completed. One observation cannot establish a
causal effect of the cache. Remove it from the next integration.

The next experiment examines whether precise source predicates can discharge
a redundant validation for the same field on the selected rows. Unrelated
fields and unverified input bytes still need the original checks. The
reference remains `305e42082` until a complete Parquet workflow improves.
