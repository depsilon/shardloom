## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014482 | 0.014613 | 0.014670 | 0.014797 |
| Context creation | 0.155062 | 0.156390 | 0.156039 | 0.158803 |
| Registration | 0.000885 | 0.000893 | 0.000893 | 0.000904 |
| Session setup | 0.170429 | 0.171896 | 0.171603 | 0.174504 |
| SQL declaration | 0.042841 | 0.044719 | 0.043316 | 0.043108 |
| Engine execution | 4.514699 | 7.861022 | 6.407144 | 3.931031 |
| Other work inside `collect()` | 0.083098 | 0.203926 | 0.074256 | 0.068702 |
| Public `collect()` | 4.597797 | 8.064948 | 6.481400 | 3.999732 |
| Arrow export | 0.273678 | 0.272350 | 0.273922 | 0.281282 |
| Execution through Arrow | 4.871475 | 8.337298 | 6.755322 | 4.281014 |
| **SQL through Arrow** | 4.914316 | 8.382017 | 6.798637 | 4.324122 |
| **With session setup** | 5.084745 | 8.553913 | 6.970240 | 4.498626 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076129 | 0.484155 | 0.314778 | 0.199135 |
| Filters | 10 | 0.128398 | 0.268858 | 0.157182 | 0.082792 |
| Grouping | 25 | 0.715128 | 1.146063 | 1.021154 | 0.677522 |
| Distinct | 5 | 0.058333 | 0.087057 | 0.062357 | 0.039292 |
| Top-K | 9 | 0.314174 | 0.581366 | 0.803963 | 0.303648 |
| Joins | 24 | 0.918002 | 2.103555 | 1.112493 | 0.818197 |
| Sets | 2 | 0.049763 | 0.056979 | 0.048070 | 0.028960 |
| Windows | 1 | 0.011904 | 0.043472 | 0.013682 | 0.014478 |
| Wide scans | 4 | 0.297521 | 0.000722 | 0.448598 | 0.128812 |
| TPC-H | 22 | 1.945348 | 3.088796 | 2.424868 | 1.638194 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.230978 | 0.657514 | 0.470186 | 0.359411 |
| Filters | 10 | 0.135809 | 0.283718 | 0.163878 | 0.089382 |
| Grouping | 25 | 0.785177 | 1.233209 | 1.090663 | 0.747460 |
| Distinct | 5 | 0.061790 | 0.094099 | 0.065419 | 0.042191 |
| Top-K | 9 | 0.322200 | 0.606261 | 0.810709 | 0.309717 |
| Joins | 24 | 0.936934 | 2.138955 | 1.129656 | 0.834465 |
| Sets | 2 | 0.051286 | 0.059883 | 0.049392 | 0.030849 |
| Windows | 1 | 0.012626 | 0.044930 | 0.014331 | 0.015106 |
| Wide scans | 4 | 0.352228 | 0.066615 | 0.500603 | 0.180634 |
| TPC-H | 22 | 2.025288 | 3.196833 | 2.503802 | 1.714908 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014482 | 0.014613 | 0.014670 | 0.014797 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155062 | 0.156390 | 0.156039 | 0.158803 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000885 | 0.000893 | 0.000893 | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170429 | 0.171896 | 0.171603 | 0.174504 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038035 | 0.039895 | 0.038398 | 0.037938 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.210908 | 7.416172 | 6.027520 | 3.642016 | — | — | — |
| Other work inside `collect()` | 0.080049 | 0.198498 | 0.071376 | 0.065794 | — | — | — |
| Public `collect()` | 4.290957 | 7.614669 | 6.098896 | 3.707810 | 2.318495 | — | — |
| Arrow export | 0.225591 | 0.225867 | 0.226140 | 0.233871 | 0.214507 | — | — |
| Execution through Arrow | 4.516549 | 7.840536 | 6.325037 | 3.941680 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.554583 | 7.880431 | 6.363435 | 3.979618 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.725012 | 8.052328 | 6.535038 | 4.154122 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014482 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155062 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000885 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170429 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038035 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.210908 | — | — | — |
| Other work inside `collect()` | 0.080049 | — | — | — |
| Public `collect()` | 4.290957 | 2.318495 | — | — |
| Arrow export | 0.225591 | 0.214507 | — | — |
| Execution through Arrow | 4.516549 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.554583 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.725012 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.178804 | 0.332927 | 0.845878 | 37.4% |
| Repeated inputs and subqueries | 9 | 0.512423 | 0.192092 | 0.320331 | 14.2% |
| Direct joins, outer joins and fanout | 22 | 0.739637 | 0.429731 | 0.309906 | 13.7% |
| Grouping and DISTINCT | 30 | 0.860926 | 0.638792 | 0.222134 | 9.8% |
| Lookups and filters | 19 | 0.366787 | 0.158682 | 0.208105 | 9.2% |
| Wide scans | 4 | 0.352228 | 0.204993 | 0.147235 | 6.5% |
| Decimal and conditional reductions | 2 | 0.157667 | 0.032820 | 0.124848 | 5.5% |
| Top-K | 9 | 0.322200 | 0.263112 | 0.059088 | 2.6% |
| Sets | 2 | 0.051286 | 0.036130 | 0.015155 | 0.7% |
| Windows | 1 | 0.012626 | 0.004359 | 0.008267 | 0.4% |
| **All common answers** | 109 | 4.554583 | 2.293637 | 2.260946 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.78% | 0.003986 | 1.675099 | 0.018913 | 0.001800 | 1.699798 |
| Joins | 24 | 21.80% | 0.003326 | 0.918002 | 0.014068 | 0.001538 | 0.936934 |
| Grouping | 24 | 16.19% | 0.007680 | 0.681585 | 0.014455 | 0.047213 | 0.750934 |
| Top-K | 9 | 7.46% | 0.001111 | 0.314174 | 0.006160 | 0.000755 | 0.322200 |
| Wide scans | 4 | 7.07% | 0.005194 | 0.297521 | 0.005436 | 0.044077 | 0.352228 |
| Filters | 10 | 3.05% | 0.001457 | 0.128398 | 0.005327 | 0.000627 | 0.135809 |
| Lookups | 9 | 1.81% | 0.014231 | 0.076129 | 0.011498 | 0.129120 | 0.230978 |
| Distinct | 5 | 1.39% | 0.000627 | 0.058333 | 0.002536 | 0.000294 | 0.061790 |
| Sets | 2 | 1.18% | 0.000273 | 0.049763 | 0.001130 | 0.000120 | 0.051286 |
| Windows | 1 | 0.28% | 0.000148 | 0.011904 | 0.000527 | 0.000047 | 0.012626 |
| **All common answers** | 109 | 100.00% | 0.038035 | 4.210908 | 0.080049 | 0.225591 | 4.554583 |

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
| Standard (80) | 2.538293 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.699798 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.316493 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.699798 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.936934 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.750934 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.352228 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.322200 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.230978 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.135809 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061790 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051286 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012626 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.699798 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.835011 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.713281 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.519350 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.316493 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.259859 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.210793 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.983006 | 4.914316 | -0.068690 |
| Including session setup | 5.155452 | 5.084745 | -0.070707 |

**Retain** on the SQL-through-Arrow total.
