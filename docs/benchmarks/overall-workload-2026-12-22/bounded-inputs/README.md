# Bounded ordering and grouping on shared inputs

[Timings and omissions](timings.md) · [All requests](cases.csv) ·
[Execution identities](environment.json) · [Same native files](../direct-vortex/manifest.json) ·
[Replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Original standalone decision, drop.** The maintainer later retained the
coverage fixes in the [combined build](../shared-ranges/README.md). On build `5a80908d5` all 111 Parquet
answers verified, including the separately checked truncating cast. SQL
declaration through Arrow return rose from 19.501098 s to 19.587965 s
(+86.868 ms). Engine time rose from 19.112911 s to 19.201148 s. Keep
`0bdc7f040` as the parent. One observation does not isolate a cause for
the change. Reuse the earlier rival observations.

Direct Vortex verified 105 of 111 answers with the same build, files and
limits. The following six calls failed in the [control](../direct-vortex/README.md).
No previously verified answer was lost.

| Call | Earlier outcome | Verified engine time in ms |
| --- | --- | ---: |
| filtered_top | timeout | 162.515 |
| top_1 | timeout | 67.339 |
| top_4 | timeout | 109.990 |
| top_16 | timeout | 276.898 |
| top_32 | timeout | 488.509 |
| pair_group | 256 MiB grant exhausted | 92.494 |

The file adapter supplies an exact null-count proof for an aligned field.
The shared ordering path still checks values while scanning. The shared
ordered aggregate checks the deferred measures before discarding losing
keys. Neither change depends on a query name or grants extra memory.

TPC-H queries 1, 5, 6, 13, 18 and 21 still reached the five-second limit
on direct Vortex. There is no full Vortex total. Retain these observations
when testing a new mechanism on the same parent.
