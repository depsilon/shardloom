## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014779 | 0.014562 | 0.014725 | 0.014829 |
| Context creation | 0.157849 | 0.156046 | 0.156555 | 0.157412 |
| Registration | 0.000938 | 0.000891 | 0.000896 | 0.000912 |
| Session setup | 0.173567 | 0.171500 | 0.172176 | 0.173153 |
| SQL declaration | 0.043982 | 0.045308 | 0.043485 | 0.043045 |
| Engine execution | 4.734484 | 8.184762 | 6.610392 | 4.101840 |
| Other work inside `collect()` | 0.084917 | 0.207807 | 0.075459 | 0.069302 |
| Public `collect()` | 4.819401 | 8.392569 | 6.685851 | 4.171141 |
| Arrow export | 0.279608 | 0.274205 | 0.276540 | 0.284536 |
| Execution through Arrow | 5.099009 | 8.666775 | 6.962391 | 4.455677 |
| **SQL through Arrow** | 5.142991 | 8.712083 | 7.005877 | 4.498722 |
| **With session setup** | 5.316557 | 8.883583 | 7.178053 | 4.671875 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077507 | 0.481886 | 0.319167 | 0.196223 |
| Filters | 10 | 0.130808 | 0.269146 | 0.158872 | 0.082101 |
| Grouping | 25 | 0.724082 | 1.173261 | 1.046149 | 0.677180 |
| Distinct | 5 | 0.058634 | 0.089693 | 0.061847 | 0.038539 |
| Top-K | 9 | 0.320508 | 0.587030 | 0.810208 | 0.304406 |
| Joins | 24 | 0.930025 | 2.121442 | 1.123625 | 0.823056 |
| Sets | 2 | 0.050296 | 0.057242 | 0.048985 | 0.029151 |
| Windows | 1 | 0.011946 | 0.044449 | 0.013660 | 0.014107 |
| Wide scans | 4 | 0.298520 | 0.000732 | 0.451575 | 0.130940 |
| TPC-H | 22 | 2.132157 | 3.359882 | 2.576304 | 1.806137 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237389 | 0.656925 | 0.475829 | 0.360274 |
| Filters | 10 | 0.138368 | 0.284222 | 0.165705 | 0.088603 |
| Grouping | 25 | 0.794918 | 1.259721 | 1.117076 | 0.744055 |
| Distinct | 5 | 0.062101 | 0.096861 | 0.064935 | 0.041391 |
| Top-K | 9 | 0.328456 | 0.612265 | 0.817042 | 0.310346 |
| Joins | 24 | 0.949328 | 2.157568 | 1.140897 | 0.839562 |
| Sets | 2 | 0.051827 | 0.060217 | 0.050349 | 0.031020 |
| Windows | 1 | 0.012657 | 0.045960 | 0.014315 | 0.014715 |
| Wide scans | 4 | 0.355289 | 0.067666 | 0.503586 | 0.185615 |
| TPC-H | 22 | 2.212658 | 3.470678 | 2.656142 | 1.883141 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014779 | 0.014562 | 0.014725 | 0.014829 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157849 | 0.156046 | 0.156555 | 0.157412 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000938 | 0.000891 | 0.000896 | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173567 | 0.171500 | 0.172176 | 0.173153 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038839 | 0.040528 | 0.038754 | 0.038108 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.350608 | 7.659018 | 6.151017 | 3.737212 | — | — | — |
| Other work inside `collect()` | 0.081747 | 0.202161 | 0.072474 | 0.066393 | — | — | — |
| Public `collect()` | 4.432355 | 7.861179 | 6.223491 | 3.803604 | 2.318495 | — | — |
| Arrow export | 0.231816 | 0.225255 | 0.228016 | 0.236755 | 0.214507 | — | — |
| Execution through Arrow | 4.664172 | 8.086433 | 6.451507 | 4.040359 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.703011 | 8.126962 | 6.490261 | 4.078467 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.876578 | 8.298461 | 6.662437 | 4.251620 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014779 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157849 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000938 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173567 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038839 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.350608 | — | — | — |
| Other work inside `collect()` | 0.081747 | — | — | — |
| Public `collect()` | 4.432355 | 2.318495 | — | — |
| Arrow export | 0.231816 | 0.214507 | — | — |
| Execution through Arrow | 4.664172 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.703011 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.876578 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.215753 | 0.332927 | 0.882827 | 36.6% |
| Repeated inputs and subqueries | 9 | 0.530655 | 0.192092 | 0.338563 | 14.1% |
| Direct joins, outer joins and fanout | 22 | 0.753782 | 0.429731 | 0.324051 | 13.4% |
| Grouping and DISTINCT | 30 | 0.870413 | 0.638792 | 0.231621 | 9.6% |
| Lookups and filters | 19 | 0.375758 | 0.158682 | 0.217076 | 9.0% |
| Decimal and conditional reductions | 2 | 0.208421 | 0.032820 | 0.175602 | 7.3% |
| Wide scans | 4 | 0.355289 | 0.204993 | 0.150296 | 6.2% |
| Top-K | 9 | 0.328456 | 0.263112 | 0.065345 | 2.7% |
| Sets | 2 | 0.051827 | 0.036130 | 0.015696 | 0.7% |
| Windows | 1 | 0.012657 | 0.004359 | 0.008298 | 0.3% |
| **All common answers** | 109 | 4.703011 | 2.293637 | 2.409374 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.95% | 0.003987 | 1.781658 | 0.019273 | 0.001865 | 1.806784 |
| Joins | 24 | 21.38% | 0.003361 | 0.930025 | 0.014406 | 0.001537 | 0.949328 |
| Grouping | 24 | 15.88% | 0.007881 | 0.690705 | 0.014664 | 0.047563 | 0.760812 |
| Top-K | 9 | 7.37% | 0.001096 | 0.320508 | 0.006124 | 0.000727 | 0.328456 |
| Wide scans | 4 | 6.86% | 0.005326 | 0.298520 | 0.005705 | 0.045738 | 0.355289 |
| Filters | 10 | 3.01% | 0.001481 | 0.130808 | 0.005456 | 0.000623 | 0.138368 |
| Lookups | 9 | 1.78% | 0.014657 | 0.077507 | 0.011929 | 0.133296 | 0.237389 |
| Distinct | 5 | 1.35% | 0.000625 | 0.058634 | 0.002547 | 0.000296 | 0.062101 |
| Sets | 2 | 1.16% | 0.000285 | 0.050296 | 0.001127 | 0.000119 | 0.051827 |
| Windows | 1 | 0.27% | 0.000142 | 0.011946 | 0.000517 | 0.000052 | 0.012657 |
| **All common answers** | 109 | 100.00% | 0.038839 | 4.350608 | 0.081747 | 0.231816 | 4.703011 |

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
| Standard (80) | 2.574144 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.806784 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.322083 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.806784 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.949328 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.760812 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.355289 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.328456 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237389 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138368 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062101 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051827 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012657 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.806784 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.851893 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.722031 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.523000 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.322083 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.257834 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.219386 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.146554 | 5.142991 | -0.003563 |
| Including session setup | 5.320049 | 5.316557 | -0.003491 |

**Retain** on the SQL-through-Arrow total.
