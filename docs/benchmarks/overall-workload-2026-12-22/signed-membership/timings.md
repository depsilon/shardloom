## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014569 | 0.014375 | 0.014748 | 0.014828 |
| Context creation | 0.157191 | 0.156179 | 0.155648 | 0.159670 |
| Registration | 0.000905 | 0.000894 | 0.000903 | 0.000926 |
| Session setup | 0.172665 | 0.171449 | 0.171299 | 0.175424 |
| SQL declaration | 0.042946 | 0.044136 | 0.043328 | 0.042968 |
| Engine execution | 15.051592 | 21.299602 | 19.137143 | 13.723304 |
| Other work inside `collect()` | 0.078529 | 0.196784 | 0.069489 | 0.062860 |
| Public `collect()` | 15.130121 | 21.496386 | 19.206633 | 13.786164 |
| Arrow export | 0.278569 | 0.274117 | 0.271695 | 0.278720 |
| Execution through Arrow | 15.408689 | 21.770503 | 19.478328 | 14.064883 |
| **SQL through Arrow** | 15.451636 | 21.814640 | 19.521655 | 14.107851 |
| **With session setup** | 15.624301 | 21.986089 | 19.692954 | 14.283275 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096553 | 0.540065 | 0.652695 | 0.270947 |
| Filters | 10 | 0.135798 | 0.242971 | 0.186178 | 0.088642 |
| Grouping | 25 | 2.088505 | 3.050109 | 2.840265 | 2.132199 |
| Distinct | 5 | 0.555545 | 0.180929 | 0.695400 | 0.541764 |
| Top-K | 9 | 1.121966 | 1.420970 | 1.833852 | 0.829774 |
| Joins | 24 | 1.352328 | 3.380417 | 1.879565 | 1.289317 |
| Sets | 2 | 0.351148 | 0.153799 | 0.343423 | 0.288598 |
| Windows | 1 | 0.038809 | 0.094406 | 0.040921 | 0.042207 |
| Wide scans | 4 | 0.621694 | 0.001052 | 0.788966 | 0.444138 |
| TPC-H | 22 | 8.689245 | 12.234884 | 9.875879 | 7.795718 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.249059 | 0.706349 | 0.801295 | 0.427735 |
| Filters | 10 | 0.143349 | 0.257858 | 0.192917 | 0.095101 |
| Grouping | 25 | 2.158164 | 3.135184 | 2.905613 | 2.197391 |
| Distinct | 5 | 0.559109 | 0.188504 | 0.698702 | 0.544861 |
| Top-K | 9 | 1.130063 | 1.444780 | 1.840800 | 0.835880 |
| Joins | 24 | 1.371286 | 3.416807 | 1.897184 | 1.305977 |
| Sets | 2 | 0.352644 | 0.156686 | 0.344869 | 0.289957 |
| Windows | 1 | 0.039528 | 0.095864 | 0.041607 | 0.042845 |
| Wide scans | 4 | 0.677346 | 0.065528 | 0.842241 | 0.498295 |
| TPC-H | 22 | 8.771088 | 12.347080 | 9.956426 | 7.869809 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014569 | 0.014375 | 0.014748 | 0.014828 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157191 | 0.156179 | 0.155648 | 0.159670 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000905 | 0.000894 | 0.000903 | 0.000926 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172665 | 0.171449 | 0.171299 | 0.175424 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038189 | 0.039509 | 0.038411 | 0.038386 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 14.165814 | 20.292499 | 18.168811 | 12.851137 | — | — | — |
| Other work inside `collect()` | 0.076413 | 0.192449 | 0.067565 | 0.061069 | — | — | — |
| Public `collect()` | 14.242227 | 20.484948 | 18.236376 | 12.912206 | 2.318495 | — | — |
| Arrow export | 0.228495 | 0.223256 | 0.221876 | 0.232493 | 0.214507 | — | — |
| Execution through Arrow | 14.470722 | 20.708204 | 18.458252 | 13.144699 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 14.508912 | 20.747713 | 18.496664 | 13.183085 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 14.681577 | 20.919162 | 18.667963 | 13.358509 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014569 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157191 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172665 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038189 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 14.165814 | — | — | — |
| Other work inside `collect()` | 0.076413 | — | — | — |
| Public `collect()` | 14.242227 | 2.318495 | — | — |
| Arrow export | 0.228495 | 0.214507 | — | — |
| Execution through Arrow | 14.470722 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 14.508912 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 14.681577 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 55.33% | 0.004241 | 7.837667 | 0.019520 | 0.001842 | 7.863270 |
| Grouping | 24 | 14.50% | 0.007856 | 2.054306 | 0.013670 | 0.047426 | 2.123258 |
| Joins | 24 | 9.55% | 0.003354 | 1.352328 | 0.014131 | 0.001474 | 1.371286 |
| Top-K | 9 | 7.92% | 0.001182 | 1.121966 | 0.006193 | 0.000722 | 1.130063 |
| Wide scans | 4 | 4.39% | 0.004886 | 0.621694 | 0.004497 | 0.046269 | 0.677346 |
| Distinct | 5 | 3.92% | 0.000631 | 0.555545 | 0.002606 | 0.000327 | 0.559109 |
| Sets | 2 | 2.48% | 0.000268 | 0.351148 | 0.001100 | 0.000127 | 0.352644 |
| Filters | 10 | 0.96% | 0.001481 | 0.135798 | 0.005461 | 0.000609 | 0.143349 |
| Lookups | 9 | 0.68% | 0.014155 | 0.096553 | 0.008709 | 0.129642 | 0.249059 |
| Windows | 1 | 0.27% | 0.000135 | 0.038809 | 0.000526 | 0.000058 | 0.039528 |
| **All common answers** | 109 | 100.00% | 0.038189 | 14.165814 | 0.076413 | 0.228495 | 14.508912 |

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
| TPC-H (21) | 7.863270 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.790097 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.855545 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.863270 | 0.552114 | 0.697298 | 0.739641 |
| Grouping (24) | 2.123258 | 0.628147 | 0.714763 | 0.756354 |
| Joins (24) | 1.371286 | 0.488573 | 0.541368 | 0.469454 |
| Top-K (9) | 1.130063 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.677346 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.559109 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.352644 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.249059 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.143349 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039528 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.863270 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 2.248090 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.543978 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.112791 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.855545 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.444857 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.440381 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 15.167200 | 15.451636 | 0.284436 |
| Including session setup | 15.338184 | 15.624301 | 0.286117 |

**Drop** on the SQL-through-Arrow total.
