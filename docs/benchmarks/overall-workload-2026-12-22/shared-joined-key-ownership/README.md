# Borrow proved join keys and share typed decimal buffers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop this trial.** All 444 answers passed. The 111 Parquet
workflows used 80.212 ms more. Four-input engine time rose by
103.606 ms even though Q03 and Q10 together recovered 240.687 ms
of the 255.033 ms lost in the original joined measure trial.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.656423 | 4.731713 | 5.060688 | 5.140900 |
| Direct Vortex | 8.202648 | 8.195238 | 8.727225 | 8.720021 |
| ORC | 6.551252 | 6.623311 | 6.942995 | 7.021198 |
| Arrow IPC | 4.158842 | 4.122509 | 4.548418 | 4.522431 |

Revision `e5a0fa3232092ba14f0154127117432f44758e70` compared with
[Joined measure pages](../shared-joined-measure-pages/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The join scheduler checked whether each grouping key carried through
an intermediate join could be borrowed for the whole extent. It kept
the existing native pages whenever that proof failed. The candidate
also borrowed resident temporal storage and shared one typed decimal
buffer reader between expression evaluation, selection and validation.
The reader covered signed widths from 8 to 128 bits.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| All TPC-H queries | 88 | 9,865.658 | 9,949.875 |
| Q03 | 4 | 788.119 | 596.253 |
| Q10 | 4 | 549.447 | 500.627 |
| Q05, Q09 and Q18 | 12 | 1,648.648 | 1,691.312 |
| Star joins | 8 | 1,472.581 | 1,477.197 |
| All joins | 96 | 4,977.930 | 4,980.484 |
| All queries | 444 | 23,569.165 | 23,672.771 |

The subsets overlap. Q01, Q14 and Q19 all increased on Parquet.
The combined trial does not isolate a cause for each movement.
Check the ownership conditions separately from the broader decimal
buffer change and bind constant arithmetic metadata once per batch.

### Independent controls

The separate proof run observed 25,298 Q03 rows reaching the grouped
measure consumer on each of Parquet, ORC and IPC. Q10 declined all
31 fact batches on each. Direct Vortex used ordinary pages for both.
Q05, Q09 and Q18 kept their original owners on every input.

A separate nullable fanout fixture produced 143,245 matches from
103,493 fact rows. Six projections covered decimal measures, dates,
text and an extra decimal grouping key across two inner joins with
duplicates on both sides. All 48 checks passed at one and four
workers on four inputs. At four workers 20 of the 24 calls used
the grouped measure consumer. This fixture and the proof counters
are outside the timed workload.
