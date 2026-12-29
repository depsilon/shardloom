# Reuse sampled integer bounds across validated group keys

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `7bff5bbd1`.** All 444 answers passed. The 111 Parquet
workflows saved 37.918 ms from SQL declaration through Arrow return.
Across four inputs the total fell from 26.832 s to 26.704 s.
The [separate CPU check](../worker-scaling-sampled-group-keys/README.md)
verified 1,332 answers. Both worker settings remain below the 90% target.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.996944 | 4.959838 | 5.406176 | 5.368258 |
| Direct Vortex | 8.333757 | 8.275883 | 8.857598 | 8.803633 |
| ORC | 7.161393 | 7.140773 | 7.555862 | 7.534016 |
| Arrow IPC | 4.611631 | 4.598264 | 5.012268 | 4.997656 |

Revision `7bff5bbd1316d382509eacba4f249dfeea33b2f8` compared with
[Scalar match fold](../shared-scalar-match-fold/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

When a validated join supplies repeated integer keys, the existing
sample can also estimate the space needed for a directory. One or two
narrow integer ranges fit within the original cache reservation. Each
column has a separate NULL slot. The directory stores only identities
established by the exact group index. A late outlier still reaches that
index. Neither a sample nor an empty slot can create a group by itself.

The [earlier attempt](../shared-matched-groups/README.md) read every
key to size the directory. This version only inspects the existing
sample. A fixture with two independent selections reused 4,066 group
identities across 4,106 rows. The exact index handled 40 rows, including
late outliers, and preserved all 19 groups. Additional tests cover
signed and unsigned endpoints, missing positions, memory denial and
cancellation. One and four workers kept stored zero separate from NULL.

| Join subset across four inputs | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: |
| Two grouped star queries | 1,952.908 | 1,897.780 |
| Filtered and wide grouped joins | 417.335 | 400.022 |
| All 96 standalone joins | 5,880.090 | 5,777.873 |

Each row measures complete queries. The total includes the two subsets
above and other joins that cannot use this directory.
