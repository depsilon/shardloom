# Binding decimal buffers once per typed column

[Timing tables](timings.md) · [111 cases](cases.csv) ·
[Decision and identities](environment.json) · [Parent](../selected-decimals/README.md) ·
[Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `a915a38ecd57a22dfa6205a50338ba779ce820d0`.** The verified 111
took 1.570076 s longer (8.05%) from SQL through Arrow. Keep the shared
selection change in `0bdc7f040` as the parent. The trial bound a typed
coefficient buffer and precision once per column instead of inspecting
the physical width at each observed value.

The [first observation](../bound-decimals/README.md) was disturbed by
concurrent work. The maintainer authorized one isolated pass. The two
admission records matched byte for byte, including source, wheel, inputs,
host, worker, thread settings and answers. Each ran the same statements
once. The saved competitors are unchanged.

| Clock in seconds, all 111 | Parent | Isolated candidate |
| --- | ---: | ---: |
| Imports | 0.014913 | 0.015311 |
| Context creation | 0.161534 | 0.164548 |
| Registration | 0.000939 | 0.000934 |
| Session setup | 0.177386 | 0.180792 |
| SQL declaration | 0.043116 | 0.047728 |
| Engine execution | 19.112911 | 20.649288 |
| Other work inside `collect()` | 0.078032 | 0.088279 |
| Public `collect()` | 19.190944 | 20.737567 |
| Arrow export | 0.267038 | 0.285878 |
| Execution through Arrow | 19.457982 | 21.023445 |
| **SQL through Arrow** | **19.501098** | **21.071174** |
| **With session setup** | **19.678484** | **21.251966** |

Both passes returned 110 ordinary matches and all 13 independently
verified monthly buckets under ShardLoom's truncating cast. The four-way
cohort stays at 109 common results. The largest increase on the isolated
run was Q21 (+543 ms). Other cases without decimal arithmetic also slowed.
These measurements decide which build to retain. They cannot isolate the
cause of the differences or establish the cost of one buffer access.
