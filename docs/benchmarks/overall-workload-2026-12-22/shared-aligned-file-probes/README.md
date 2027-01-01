# Resolve Vortex probe obligations before aligning reads

[Timing breakdown](timings.md) · [All 111 calls](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md#comparing-a-change-to-one-reader)

**Drop G222.** Revision `7897816f8b7c0ecdb248b9487e39b6d22dcd792a` used
[G220](../shared-static-page-filters/README.md) as the reader control.
The intervening [G221](../shared-bounded-vortex-leaves/README.md)
changes had been removed. The same 111 direct Vortex answers passed,
including the independently checked truncating cast. SQL through Arrow
rose from 7.326624 to 7.417635 s. Engine execution rose from 6.805280
to 6.875991 s. Restore G220. Other readers and rivals were unchanged.

## Physical work and proof

The candidate priced hidden fields and assigned physical groups using
the obligations remaining at file delivery. It left the original
filters available for estimating population. An installed gapless
interval can satisfy its exact membership mask. A direct join with
only a pushed range still checks every surviving key against the
sealed build. Residuals, ordered prefixes, unsupported projections,
missing predicates and unresolved membership preserve the original
boundaries. The allocation check includes all active and held batches.

In the 98,304-row fixture, four lanes requested 13 physical groups
once each. The fixed 8,192-row boundaries would have split 11 of
the groups. The fixture includes NULLs, repeated build keys and a
second version missing a key inside the range. Both returned exact
counts and sums at one and four lanes and released their grants.
The page counter covers the probe only. The separate build contract
checked every build row. These counts do not measure physical bytes.

| Direct Vortex subset | G220 engine, ms | G222 engine, ms |
| --- | ---: | ---: |
| Joins | 1,513.180 | 1,426.301 |
| TPC-H | 2,627.474 | 2,724.057 |
| Grouping | 1,161.449 | 1,186.339 |
| Four wide lookups | 221.215 | 228.419 |
| Four wide sums | 0.706 | 0.741 |
| Eight cases with 256 MiB | 435.909 | 429.101 |

Engine time fell on 16 calls and SQL through Arrow on 17. The largest
engine changes were a 34.268 ms decrease on skewed fanout and increases
of 19.704 ms on Q09 and 18.671 ms on Q03. Subsets overlap. The single
pass establishes the decision without assigning each change to the
alignment rule. Further work needs to distinguish fewer repeated
visits from extra pages and changes in the surrounding operators.

The 2 GiB and 256 MiB maximum native reservations changed from
205,831,738 to 205,821,834 bytes and from 16,499,797 to 16,590,769
bytes respectively. Native checks passed 2,041 with six ignored.
Workspace tests, Clippy, 66 CLI tests, installed checks and independent
operator controls passed. No additional CPU study was run.
