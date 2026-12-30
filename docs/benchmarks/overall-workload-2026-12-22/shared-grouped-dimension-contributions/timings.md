## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014730 | 0.014567 | 0.014602 | 0.014892 |
| Context creation | 0.156730 | 0.156194 | 0.157087 | 0.160141 |
| Registration | 0.000888 | 0.000892 | 0.000891 | 0.000915 |
| Session setup | 0.172348 | 0.171653 | 0.172580 | 0.175948 |
| SQL declaration | 0.043271 | 0.045298 | 0.042757 | 0.044192 |
| Engine execution | 3.991193 | 6.842574 | 5.390480 | 3.473831 |
| Other work inside `collect()` | 0.084974 | 0.207400 | 0.074384 | 0.070651 |
| Public `collect()` | 4.076167 | 7.049974 | 5.464864 | 3.544482 |
| Arrow export | 0.275035 | 0.273646 | 0.274948 | 0.293860 |
| Execution through Arrow | 4.351203 | 7.323619 | 5.739812 | 3.838342 |
| **SQL through Arrow** | 4.394474 | 7.368918 | 5.782569 | 3.882535 |
| **With session setup** | 4.566822 | 7.540570 | 5.955149 | 4.058483 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078583 | 0.488036 | 0.322197 | 0.215868 |
| Filters | 10 | 0.130156 | 0.270520 | 0.159253 | 0.081062 |
| Grouping | 25 | 0.726544 | 1.157075 | 1.028274 | 0.679955 |
| Distinct | 5 | 0.059408 | 0.087420 | 0.060586 | 0.038505 |
| Top-K | 9 | 0.316027 | 0.575630 | 0.808274 | 0.309506 |
| Joins | 24 | 0.793224 | 1.519617 | 0.952275 | 0.724834 |
| Sets | 2 | 0.050496 | 0.057023 | 0.048152 | 0.028926 |
| Windows | 1 | 0.011841 | 0.043129 | 0.013702 | 0.014026 |
| Wide scans | 4 | 0.298524 | 0.000718 | 0.000417 | 0.142360 |
| TPC-H | 22 | 1.526390 | 2.643405 | 1.997350 | 1.238789 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237838 | 0.662511 | 0.479758 | 0.385207 |
| Filters | 10 | 0.137797 | 0.285772 | 0.166050 | 0.087662 |
| Grouping | 25 | 0.797054 | 1.244004 | 1.096266 | 0.749566 |
| Distinct | 5 | 0.062873 | 0.094574 | 0.063630 | 0.041491 |
| Top-K | 9 | 0.324092 | 0.600963 | 0.814970 | 0.315672 |
| Joins | 24 | 0.812939 | 1.555403 | 0.969409 | 0.741425 |
| Sets | 2 | 0.052073 | 0.059989 | 0.049506 | 0.030801 |
| Windows | 1 | 0.012591 | 0.044628 | 0.014367 | 0.014721 |
| Wide scans | 4 | 0.351594 | 0.067602 | 0.052425 | 0.198642 |
| TPC-H | 22 | 1.605624 | 2.753473 | 2.076189 | 1.317348 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014730 | 0.014567 | 0.014602 | 0.014892 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156730 | 0.156194 | 0.157087 | 0.160141 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000888 | 0.000892 | 0.000891 | 0.000915 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172348 | 0.171653 | 0.172580 | 0.175948 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038572 | 0.040535 | 0.038035 | 0.039383 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.786210 | 6.542228 | 5.117992 | 3.280679 | — | — | — |
| Other work inside `collect()` | 0.081868 | 0.201868 | 0.071450 | 0.067679 | — | — | — |
| Public `collect()` | 3.868078 | 6.744096 | 5.189443 | 3.348358 | 2.318495 | — | — |
| Arrow export | 0.227983 | 0.225978 | 0.227226 | 0.245213 | 0.214507 | — | — |
| Execution through Arrow | 4.096061 | 6.970074 | 5.416668 | 3.593571 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.134633 | 7.010608 | 5.454704 | 3.632954 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.306981 | 7.182261 | 5.627284 | 3.808902 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014730 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156730 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000888 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172348 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038572 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.786210 | — | — | — |
| Other work inside `collect()` | 0.081868 | — | — | — |
| Public `collect()` | 3.868078 | 2.318495 | — | — |
| Arrow export | 0.227983 | 0.214507 | — | — |
| Execution through Arrow | 4.096061 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.134633 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.306981 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## Where to investigate first

Each common answer contributes one Parquet workflow. The reference is the fastest
eligible local rival on that request. The 256 MiB cases compare with DuckDB and
DataFusion only. Negative gaps count toward the net total. These are whole-query
differences, so a large gap calls for investigation and does not predict the gain.

| Shared work to investigate | Calls | ShardLoom, s | Reference, s | Net gap, s | Share of gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| Selective joins and late payloads | 11 | 0.832354 | 0.332927 | 0.499427 | 27.1% |
| Direct joins, outer joins and fanout | 22 | 0.731339 | 0.429731 | 0.301608 | 16.4% |
| Repeated inputs and subqueries | 9 | 0.457016 | 0.192092 | 0.264924 | 14.4% |
| Grouping and DISTINCT | 30 | 0.872783 | 0.638792 | 0.233991 | 12.7% |
| Lookups and filters | 19 | 0.375635 | 0.158682 | 0.216953 | 11.8% |
| Wide scans | 4 | 0.351594 | 0.204993 | 0.146601 | 8.0% |
| Decimal and conditional reductions | 2 | 0.125156 | 0.032820 | 0.092337 | 5.0% |
| Top-K | 9 | 0.324092 | 0.263112 | 0.060980 | 3.3% |
| Sets | 2 | 0.052073 | 0.036130 | 0.015943 | 0.9% |
| Windows | 1 | 0.012591 | 0.004359 | 0.008232 | 0.4% |
| **All common answers** | 109 | 4.134633 | 2.293637 | 1.840996 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.80% | 0.003963 | 1.355512 | 0.019308 | 0.001832 | 1.380615 |
| Joins | 24 | 20.95% | 0.003459 | 0.793224 | 0.014713 | 0.001542 | 0.812939 |
| Grouping | 24 | 18.29% | 0.007786 | 0.692439 | 0.014681 | 0.047316 | 0.762222 |
| Top-K | 9 | 8.35% | 0.001137 | 0.316027 | 0.006195 | 0.000733 | 0.324092 |
| Wide scans | 4 | 7.88% | 0.005061 | 0.298524 | 0.005464 | 0.042545 | 0.351594 |
| Filters | 10 | 3.44% | 0.001515 | 0.130156 | 0.005509 | 0.000617 | 0.137797 |
| Lookups | 9 | 2.08% | 0.014594 | 0.078583 | 0.011748 | 0.132913 | 0.237838 |
| Distinct | 5 | 1.57% | 0.000614 | 0.059408 | 0.002543 | 0.000308 | 0.062873 |
| Sets | 2 | 1.33% | 0.000292 | 0.050496 | 0.001157 | 0.000128 | 0.052073 |
| Windows | 1 | 0.31% | 0.000150 | 0.011841 | 0.000550 | 0.000050 | 0.012591 |
| **All common answers** | 109 | 100.00% | 0.038572 | 3.786210 | 0.081868 | 0.227983 | 4.134633 |

## Coverage on all 111 cases

| Status | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| pass | 110 | 110 | 110 | 109 |
| semantics | 1 | 1 | 1 | 1 |
| mismatch | 0 | 0 | 0 | 1 |
| error | 0 | 0 | 0 | 0 |
| timeout | 0 | 0 | 0 | 0 |

## Workloads on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 2.429855 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.380615 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.324163 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.380615 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.812939 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.762222 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.351594 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.324092 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237838 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137797 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062873 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052073 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012591 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.380615 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.852116 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.575010 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.518110 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.324163 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263304 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.221315 | 0.098949 | 0.128492 | 0.108228 |

## Supplied Linux run

| Sum of SQL-through-Arrow medians in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 23.812932 | 4.838432 | 5.287766 | 5.654170 |
| Constrained (8) | 3.318697 | 1.022512 | 1.080204 | 1.236675 |
| TPC-H (1) | 1.291782 | 0.037937 | 0.045815 | 0.059169 |
| All (89) | 28.423411 | 5.898881 | 6.413785 | 6.950014 |

## ShardLoom decision on all 111 verified calls

SQL through Arrow includes the independently checked truncating cast. The cross-engine table above excludes different answers.

| Clock in seconds | Parent | Candidate | Change |
| --- | ---: | ---: | ---: |
| SQL through Arrow | 4.406987 | 4.394474 | -0.012513 |
| Including session setup | 4.579422 | 4.566822 | -0.012600 |

**Retain** on the SQL-through-Arrow total.
