# Resolve only referenced dictionary labels in shared group and set operations

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `f35822e8f`.** All 444 answers passed. Parquet saved
5.144 ms over 111 SQL calls through Arrow return. The four inputs
saved 148.683 ms in total. The [separate CPU check](../worker-scaling-referenced-labels/README.md)
verified all 1,332 answers. Full-request CPU use held at 84.6% on
four workers and rose from 67.6% to 68.5% on automatic ten.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.749571 | 4.744859 | 5.153296 | 5.148153 |
| Direct Vortex | 8.180929 | 8.127037 | 8.702515 | 8.647628 |
| ORC | 6.839917 | 6.779138 | 7.227520 | 7.167885 |
| Arrow IPC | 4.322199 | 4.291591 | 4.709663 | 4.680645 |

Revision `f35822e8fa2093d5a8002dbddbfbd95357aeddca` compared with
[Text domain reuse](../shared-text-domain-reuse/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

After a group admits its dictionary, the first reference to a label
in a batch assigns its group identity. Further uses need only the
checked position. A new batch clears those assignments. It must
compare the actual bytes against the retained labels, even if the
new dictionary has the same size. NULL codes and NULL labels
share the SQL null group. Overflow or an inexact directory keeps
the exact lookup.

The sparse control used dictionaries of 512, 31, 512 and 512 entries
and changed the code order and key order. It consulted three non-null labels
per batch, including duplicate values. The first batch introduced
two labels, the next introduced one and the last two introduced
none. Text and binary keys, repeated references, invalid and masked
codes, late failures, memory pressure and cancellation were checked.
Grouping, membership and ordered groups share the same code bounds
and validity checks.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Mixed text and integer keys | 16 | 1,146.582 | 1,045.685 |
| Integer keys | 32 | 867.964 | 868.668 |
| All grouping | 100 | 3,750.207 | 3,645.217 |
| Distinct | 20 | 248.630 | 246.409 |
| Sets | 8 | 184.701 | 186.932 |
| Lookups | 36 | 1,086.186 | 1,077.566 |
| Top-K | 36 | 2,329.882 | 2,320.030 |

The first two rows are subsets of grouping. They cover `text_int` and
the pair `high_group` and `pair_group`, respectively. Mixed grouping
saved 100.897 ms (8.8%), including 53.595 ms on ORC and 42.560 ms
on IPC. Integer grouping was nearly unchanged. Sets took 2.232 ms
more. The measurements cover each whole request. A single pass
cannot attribute the smaller differences to one code change.
