# Retained shared ranges and gather

[Measured clocks](timings.md) · [Every case](cases.csv) ·
[Build and input identities](environment.json) · [Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `44939d55d6525cdbee7bca6fe6026cfcfac7cd70` by maintainer
decision on December 23.** This is the comparison parent for subsequent
work. It restores seven direct Vortex answers on the same 17 files,
including all six from the [bounded input trial](../bounded-inputs/README.md).
The original performance verdict is preserved in the generated report.
This is a coverage decision. The Parquet workflow took 295.549 ms longer
than the [previous retained build](../selected-decimals/README.md).

| Verified observations | Previous parent | Bounded inputs | Retained build |
| --- | ---: | ---: | ---: |
| Parquet answers of 111 | 111 | 111 | 111 |
| Parquet engine, seconds | 19.112911 | 19.201148 | 19.403798 |
| Parquet SQL through Arrow, seconds | 19.501098 | 19.587965 | 19.796647 |
| Direct Vortex answers of 111 | 99 | 105 | 106 |

Both inputs use the same installed wheel per observation. ShardLoom's
independently checked truncating cast counts locally. The four-engine
table uses 109 common answers and the original local competitor results.
No result from a different build fills a gap in the Vortex column.

The group with a 256 MiB limit and five ordered prefixes continue to
pass. TPC-H 6 on Vortex now completes in 467.620 ms of engine time.
TPC-H 1, 5, 13, 18 and 21 reached the five-second deadline. No complete
Vortex time is available. There were no new missing answers.

## Work removed and limits of the evidence

The shared decimal reader splits proven positions at physical chunk
boundaries and admits bounded storage before decoding. Keys, copies and
validation use the selected spans. On an independent fixture, each of
the key and copy checks resolves three intersecting spans for 12,286
selected values. Invalid values outside the selection remain unobserved.
The numeric gather uses an existing set of checked positions for supported
host segments. Other representations retain the logical gather. Both paths
enforce the same extent, null and floating-point checks.

The run measured both changes together. It does not isolate a speedup
from either one. Keep the original failure cases visible when comparing
later builds. Compare Parquet against this exact receipt, and check Vortex
coverage separately under identical limits.
