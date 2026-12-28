## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014658 | 0.014545 | 0.014693 | 0.014722 |
| Context creation | 0.158751 | 0.155800 | 0.156577 | 0.158222 |
| Registration | 0.000911 | 0.000890 | 0.000897 | 0.000910 |
| Session setup | 0.174319 | 0.171236 | 0.172168 | 0.173855 |
| SQL declaration | 0.043232 | 0.044943 | 0.042721 | 0.043180 |
| Engine execution | 5.433498 | 9.393026 | 7.695258 | 5.033058 |
| Other work inside `collect()` | 0.084526 | 0.199217 | 0.074097 | 0.068852 |
| Public `collect()` | 5.518024 | 9.592243 | 7.769355 | 5.101909 |
| Arrow export | 0.277270 | 0.273767 | 0.276624 | 0.288389 |
| Execution through Arrow | 5.795294 | 9.866010 | 8.045979 | 5.390298 |
| **SQL through Arrow** | 5.838526 | 9.910953 | 8.088700 | 5.433478 |
| **With session setup** | 6.012846 | 10.082189 | 8.260868 | 5.607332 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076899 | 0.460402 | 0.324258 | 0.202639 |
| Filters | 10 | 0.140457 | 0.246071 | 0.172054 | 0.092737 |
| Grouping | 25 | 0.758253 | 1.454683 | 1.166899 | 0.774926 |
| Distinct | 5 | 0.056580 | 0.122021 | 0.061594 | 0.037375 |
| Top-K | 9 | 0.327638 | 1.040548 | 0.971113 | 0.451380 |
| Joins | 24 | 1.281161 | 2.485557 | 1.533809 | 1.180719 |
| Sets | 2 | 0.050951 | 0.079840 | 0.049038 | 0.029309 |
| Windows | 1 | 0.012526 | 0.068596 | 0.013733 | 0.015188 |
| Wide scans | 4 | 0.518758 | 0.000733 | 0.695815 | 0.348011 |
| TPC-H | 22 | 2.210275 | 3.434576 | 2.706944 | 1.900774 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234523 | 0.632459 | 0.476131 | 0.368274 |
| Filters | 10 | 0.148041 | 0.261128 | 0.178750 | 0.099232 |
| Grouping | 25 | 0.827949 | 1.540143 | 1.237390 | 0.843731 |
| Distinct | 5 | 0.060033 | 0.128905 | 0.064635 | 0.040364 |
| Top-K | 9 | 0.335601 | 1.064165 | 0.977701 | 0.457293 |
| Joins | 24 | 1.300294 | 2.521251 | 1.551007 | 1.196967 |
| Sets | 2 | 0.052448 | 0.082721 | 0.050414 | 0.031140 |
| Windows | 1 | 0.013294 | 0.069978 | 0.014360 | 0.015845 |
| Wide scans | 4 | 0.574912 | 0.065585 | 0.751158 | 0.402608 |
| TPC-H | 22 | 2.291430 | 3.544619 | 2.787153 | 1.978024 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014658 | 0.014545 | 0.014693 | 0.014722 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158751 | 0.155800 | 0.156577 | 0.158222 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000911 | 0.000890 | 0.000897 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174319 | 0.171236 | 0.172168 | 0.173855 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038108 | 0.040167 | 0.037986 | 0.038126 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.052654 | 8.845645 | 7.224272 | 4.662118 | — | — | — |
| Other work inside `collect()` | 0.081307 | 0.193955 | 0.071189 | 0.065924 | — | — | — |
| Public `collect()` | 5.133961 | 9.039600 | 7.295461 | 4.728042 | 2.318495 | — | — |
| Arrow export | 0.228975 | 0.225510 | 0.227376 | 0.240518 | 0.214507 | — | — |
| Execution through Arrow | 5.362935 | 9.265110 | 7.522838 | 4.968560 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.401044 | 9.305278 | 7.560823 | 5.006686 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.575363 | 9.476514 | 7.732991 | 5.180541 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014658 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158751 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000911 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174319 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038108 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.052654 | — | — | — |
| Other work inside `collect()` | 0.081307 | — | — | — |
| Public `collect()` | 5.133961 | 2.318495 | — | — |
| Arrow export | 0.228975 | 0.214507 | — | — |
| Execution through Arrow | 5.362935 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.401044 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.575363 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.350673 | 0.332927 | 1.017746 | 32.8% |
| Direct joins, outer joins and fanout | 22 | 0.988388 | 0.429731 | 0.558657 | 18.0% |
| Repeated inputs and subqueries | 9 | 0.572333 | 0.192092 | 0.380241 | 12.2% |
| Wide scans | 4 | 0.574912 | 0.204993 | 0.369919 | 11.9% |
| Grouping and DISTINCT | 30 | 0.923566 | 0.638792 | 0.284774 | 9.2% |
| Lookups and filters | 19 | 0.382564 | 0.158682 | 0.223882 | 7.2% |
| Decimal and conditional reductions | 2 | 0.207265 | 0.032820 | 0.174445 | 5.6% |
| Top-K | 9 | 0.335601 | 0.263112 | 0.072490 | 2.3% |
| Sets | 2 | 0.052448 | 0.036130 | 0.016318 | 0.5% |
| Windows | 1 | 0.013294 | 0.004359 | 0.008934 | 0.3% |
| **All common answers** | 109 | 5.401044 | 2.293637 | 3.107407 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.88% | 0.004021 | 1.863372 | 0.019363 | 0.001853 | 1.888609 |
| Joins | 24 | 25.36% | 0.003333 | 1.281161 | 0.014285 | 0.001515 | 1.300294 |
| Grouping | 24 | 14.34% | 0.007704 | 0.724312 | 0.014681 | 0.046591 | 0.793288 |
| Wide scans | 4 | 10.27% | 0.005049 | 0.518758 | 0.005516 | 0.045589 | 0.574912 |
| Top-K | 9 | 6.48% | 0.001105 | 0.327638 | 0.006109 | 0.000750 | 0.335601 |
| Filters | 10 | 2.78% | 0.001492 | 0.140457 | 0.005470 | 0.000622 | 0.148041 |
| Lookups | 9 | 1.52% | 0.014365 | 0.076899 | 0.011669 | 0.131591 | 0.234523 |
| Distinct | 5 | 1.12% | 0.000615 | 0.056580 | 0.002544 | 0.000295 | 0.060033 |
| Sets | 2 | 1.01% | 0.000272 | 0.050951 | 0.001111 | 0.000114 | 0.052448 |
| Windows | 1 | 0.25% | 0.000152 | 0.012526 | 0.000561 | 0.000055 | 0.013294 |
| **All common answers** | 109 | 100.00% | 0.038108 | 5.052654 | 0.081307 | 0.228975 | 5.401044 |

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
| Standard (80) | 3.170814 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.888609 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.341622 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.888609 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.300294 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.793288 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.574912 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.335601 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234523 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148041 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060033 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052448 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013294 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.888609 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.046508 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.889250 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.750254 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.341622 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.266132 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.218670 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.827566 | 5.838526 | 0.010960 |
| Including session setup | 6.002435 | 6.012846 | 0.010411 |

**Drop** on the SQL-through-Arrow total.
