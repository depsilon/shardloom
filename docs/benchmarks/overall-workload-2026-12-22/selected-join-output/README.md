# Transfer only validated matches still needed by a later join

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers verified. Parquet SQL through Arrow
fell by 11.591 ms. The largest movement was on direct Vortex where Q18
engine time fell from 1,983.423 to 443.425 ms. The 22 direct Vortex
TPC-H statements together went from 10.115 to 8.473 s. ORC engine time
increased by 106.480 ms across all 111 statements.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 9.577241 | 9.563081 | 9.969464 | 9.957873 |
| Direct Vortex | 18.025062 | 16.389007 | 18.528943 | 16.895964 |
| ORC | 13.790360 | 13.896840 | 14.168055 | 14.277740 |
| Arrow IPC | 9.030191 | 8.999549 | 9.403778 | 9.374270 |

Revision `6a7d2d714a4064a6593d30e24a6c8b0d9a971bd3` compared with
[weighted join counts](../weighted-join-counts/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [transfer check](../../../../shardloom-vortex/src/local_primitives/native_relational_join_output.rs)
uses a later join's membership test when pushing that test across the
earlier inputs would skip checks. The first join still matches every
key, validates matched text in order and owns its build positions. An
unpatched single signed decimal part can prove the entire coefficient
domain fits. A charged bitmap admits possible matches for transfer.
A positive is only a candidate for the later join's exact comparison.

On the separate direct Vortex control, 5,287 of 1,220,000 build
positions survived the conservative test. The final answer still had
48 rows. Temporary counters showed 5,317 decimal point reads and 5,293
numeric gathers. The earlier diagnostic on the same fixture counted
1,187,029 and 1,220,000 respectively. These counts are outside scoring.
For Parquet the earlier restriction already left 48 build rows. The
scored Q18 engine time there went from 220.684 to 218.202 ms.

The [focused controls](../../../../shardloom-vortex/src/local_primitives/native_relational_join_output_tests.rs)
exercise duplicate keys across batches, outer joins, dense domains, exact
errors on discarded text, cancellation and coefficient width. The earlier
build is still constructed. Avoiding its work is a separate opportunity.
