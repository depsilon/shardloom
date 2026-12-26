# Apply necessary predicates before the next join

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. Parquet SQL through
Arrow improved by 302.348 ms. The 111-statement engine totals fell
across all four inputs.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 9.084995 | 8.783626 | 9.475088 | 9.172740 |
| Direct Vortex | 15.478041 | 14.615730 | 15.981073 | 15.118610 |
| ORC | 13.306340 | 12.979810 | 13.685696 | 13.360238 |
| Arrow IPC | 8.518761 | 8.256345 | 8.894631 | 8.634176 |

Revision `b53689b3ff5d49af11905c73738010f41d66ffa4` compared with
[join match screening](../join-match-screening/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [planner](../../../../shardloom-vortex/src/local_primitive_relational_join_domains.rs)
extracts a necessary equality condition on each eligible column only
when every alternative supplies it. The original predicate still compares
the values together. A cross-pair that passes two separate tests can fail
the original condition. The join cannot remove a required outer row.

The [payload validator](../../../../shardloom-vortex/src/local_primitives/native_payload_validation_typed.rs)
checks narrow decimal coefficients at the selected positions, including
through dictionary codes. A held text input needs its own evidence before
being used to remove earlier rows. Tests cover aliases, NULLs, cross-pairs,
invalid hidden fields, missing matches, unsupported domains and cancellation.

| Q07 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 240.992 | 1,139.479 | 334.045 | 189.946 |
| Trial | 140.680 | 364.734 | 234.960 | 97.021 |

On a separate Q07 fixture, the final trial made 178,796 individual decimal
reads on direct Vortex, down from 2,226,098 during development.
Parquet went from 237,818 to 19,182. Those counters compare intermediate
implementations on independent inputs. They were removed before scoring.
The 111-statement comparison also includes changes on unrelated queries.
No per-query difference establishes a repeatable speedup on its own.
