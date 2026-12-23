# Shared join and selected value handling

[Measured clocks](timings.md) · [All cases](cases.csv) ·
[Build and input identities](environment.json) · [Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `e20bb01588fc48eabaac8f7f9dcd186ff8375fbd`.** Against the
[retained parent](../shared-ranges/README.md) the 111-call Parquet workflow
decreased by 404,444,583 ns (2.04%). This is one observation per request.
The decision covers the combined change. It does not isolate individual
mechanisms or measure their variance.

| Verified observations | Parent | Candidate |
| --- | ---: | ---: |
| Parquet answers of 111 | 111 | 111 |
| Parquet engine, seconds | 19.403798 | 18.997588 |
| Parquet SQL through Arrow, seconds | 19.796647 | 19.392202 |
| Direct Vortex answers of 111 | 106 | 110 |

Each input used the same installed wheel for a given build. Both runs
used the frozen input manifests, worker count, per-case budgets and
five-second query limit. The local total includes the independently
checked truncating cast. The 109 common answers reuse all three local
competitor controls. No competitor ran again.

## Direct Vortex

Four more queries returned the expected answers on the same 17 files.
The only remaining timeout was TPC-H 21. There is no complete Vortex
total. No earlier result fills that gap.

| TPC-H | Parent | Candidate engine, ms |
| --- | --- | ---: |
| 1 | timeout | 896.146 |
| 5 | timeout | 4,823.409 |
| 13 | timeout | 2,540.248 |
| 18 | timeout | 4,579.952 |
| 21 | timeout | timeout |

## Shared execution contract

- Keep residual comparisons on matched positions. Avoid repeated evaluation
  of a proven join equality. Batch eligible build-side predicates while
  preserving duplicate positions, unmatched rows and hidden value checks.
- Reuse a retained numeric key only for its own output column. Read sparse
  integer positions from native storage with the provider's base offset and
  patch corrections. Check dictionary codes against the visible slice.
  Preserve the temporal type when its complete storage domain is valid.
- Resolve decimal selections in encounter order, including masked rows
  and repeated positions across slices. For a single signed part, observe
  the selected coefficient before applying the caller's precision policy.

The public SQL and DataFrame checks, selected-value tests and paired
fixtures supplement the measured workload. They do not contribute to
the reported clocks. No plan choice depends on a statement, table name,
query number or input filename.
