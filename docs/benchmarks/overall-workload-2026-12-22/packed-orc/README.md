# Bounded ORC integer reads

[Timing breakdown](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md#comparing-a-change-to-one-reader)

**Retain the ORC reader in `c9ddc8c57899fee2c6134cebb0b2dbf2c46f0e48`.**
Against the [same-input parent](../oriented-witnesses/README.md), 110 of
111 queries improved in both engine and SQL-through-Arrow time. All 111
answers verified. The clustered point lookup rose from 81.06 to 88.93 ms
through Arrow. Each run used the same ORC generation, answer checks,
concurrency, memory policies and timeout. No other format or rival ran
for this comparison.

| Seconds | Parent | Candidate | Change |
| --- | ---: | ---: | ---: |
| Engine | 23.841660 | 21.211813 | −11.03% |
| SQL through Arrow | 24.226393 | 21.602023 | −10.83% |

The reader takes at most 1 KiB per packed block. A complete contiguous
512-value run at 64 bits now needs four reads for the packed values.
The previous reader issued one per value. The test counts calls at the
decoder boundary, independent of block compression and disk traffic.

Top-K accounts for 0.843 s of the engine reduction. The widest two
Top-K statements went from 1.172 and 0.597 s to 0.742 and 0.377 s.
Joins and TPC-H each saved about 0.49 s. The change ends at the integer
reader. All consumers use the same shared engine and memory controller.
A single pass establishes the local decision, with no estimate of variance.
