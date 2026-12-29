# Reuse checked text domains through grouping and membership

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `2a453019d`.** All 444 answers passed. The 111 Parquet
workflows saved 52.951 ms from SQL declaration through Arrow return.
The four inputs saved 151.911 ms together. The [CPU check](../worker-scaling-text-domain-reuse/README.md)
verified 1,332 answers. Worker use held at 84.6% with four workers and
fell from 68.4% to 67.6% on automatic ten.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.800388 | 4.749571 | 5.206247 | 5.153296 |
| Direct Vortex | 8.183526 | 8.180929 | 8.712869 | 8.702515 |
| ORC | 6.884027 | 6.839917 | 7.281255 | 7.227520 |
| Arrow IPC | 4.348229 | 4.322199 | 4.744535 | 4.709663 |

Revision `2a453019de6a3749bbcb372facd91c847fda6836` compared with
[Bound join probes](../shared-bound-join-probes/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

When Vortex has already validated an immutable host view of the entire
text domain, membership and value consumers can skip a second UTF-8
walk. Eager hashing reads the checked bytes. Ordered grouping, text
membership and tokenization can use bytes without converting them back
to strings. A dictionary’s physical positions, NULLs and offsets still
need their own checks. Binary inputs keep their structural checks.
The proof concerns a particular value domain and mask length. It cannot
move to another column or file.

The four-value fixture contains three present values and one NULL.
The three consumers performed nine UTF-8 checks on an unproved view
and none on the checked view. Both versions still rejected a late
out-of-bounds code. The tests compare plain and dictionary inputs,
multibyte values, embedded NULs, both order directions and NULL
placements, cancellation, unproved offsets and tight memory.
Each consumer released its own credits while the input stayed alive.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Mixed text and integer keys | 16 | 1,296.190 | 1,146.582 |
| Integer keys | 32 | 872.748 | 867.964 |
| All grouping | 100 | 3,903.868 | 3,750.207 |
| Filters | 40 | 642.003 | 646.592 |
| Lookups | 36 | 1,073.314 | 1,086.186 |
| Top-K | 36 | 2,300.868 | 2,329.882 |
| Joins | 96 | 5,002.890 | 4,986.193 |

The first two rows are subsets of grouping. They cover `text_int` and
the pair `high_group` and `pair_group`, respectively. The mixed calls
saved 11.5% across all four inputs. Lookups and Top-K took longer.
The totals include each call's entire engine execution. One pass
cannot isolate a specific cause for the smaller changes.
