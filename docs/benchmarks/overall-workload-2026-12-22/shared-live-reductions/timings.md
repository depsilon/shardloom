## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014892 | 0.014851 | 0.014657 | 0.014751 |
| Context creation | 0.158532 | 0.157937 | 0.156940 | 0.157816 |
| Registration | 0.000894 | 0.000921 | 0.000902 | 0.000898 |
| Session setup | 0.174319 | 0.173709 | 0.172500 | 0.173464 |
| SQL declaration | 0.042748 | 0.044080 | 0.042800 | 0.042552 |
| Engine execution | 5.964179 | 10.602751 | 8.510793 | 5.652047 |
| Other work inside `collect()` | 0.078495 | 0.194984 | 0.068732 | 0.063350 |
| Public `collect()` | 6.042674 | 10.797735 | 8.579525 | 5.715397 |
| Arrow export | 0.282157 | 0.273238 | 0.277992 | 0.289674 |
| Execution through Arrow | 6.324831 | 11.070973 | 8.857517 | 6.005071 |
| **SQL through Arrow** | 6.367579 | 11.115053 | 8.900317 | 6.047623 |
| **With session setup** | 6.541897 | 11.288762 | 9.072817 | 6.221088 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078573 | 0.446560 | 0.316899 | 0.207859 |
| Filters | 10 | 0.139927 | 0.238601 | 0.170439 | 0.085228 |
| Grouping | 25 | 0.916943 | 1.677689 | 1.501062 | 0.938302 |
| Distinct | 5 | 0.170995 | 0.181756 | 0.206062 | 0.153894 |
| Top-K | 9 | 0.343008 | 1.108644 | 1.059772 | 0.555127 |
| Joins | 24 | 1.336325 | 3.256496 | 1.615850 | 1.251194 |
| Sets | 2 | 0.049891 | 0.076126 | 0.055644 | 0.030130 |
| Windows | 1 | 0.011871 | 0.067055 | 0.013671 | 0.013967 |
| Wide scans | 4 | 0.600937 | 0.000723 | 0.775571 | 0.430277 |
| TPC-H | 22 | 2.315710 | 3.549103 | 2.795824 | 1.986070 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.236269 | 0.615128 | 0.468526 | 0.367631 |
| Filters | 10 | 0.147442 | 0.253646 | 0.177223 | 0.091786 |
| Grouping | 25 | 0.987404 | 1.760886 | 1.568429 | 1.004943 |
| Distinct | 5 | 0.174564 | 0.188989 | 0.209168 | 0.156875 |
| Top-K | 9 | 0.351041 | 1.132595 | 1.066538 | 0.561081 |
| Joins | 24 | 1.355642 | 3.292531 | 1.633359 | 1.267928 |
| Sets | 2 | 0.051450 | 0.079028 | 0.056977 | 0.032015 |
| Windows | 1 | 0.012599 | 0.068469 | 0.014307 | 0.014612 |
| Wide scans | 4 | 0.656140 | 0.064839 | 0.829980 | 0.484105 |
| TPC-H | 22 | 2.395026 | 3.658942 | 2.875809 | 2.066646 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014892 | 0.014851 | 0.014657 | 0.014751 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158532 | 0.157937 | 0.156940 | 0.157816 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000894 | 0.000921 | 0.000902 | 0.000898 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174319 | 0.173709 | 0.172500 | 0.173464 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037956 | 0.039461 | 0.038095 | 0.037847 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.562054 | 10.075918 | 8.026145 | 5.246352 | — | — | — |
| Other work inside `collect()` | 0.076404 | 0.190724 | 0.066783 | 0.061521 | — | — | — |
| Public `collect()` | 5.638457 | 10.266642 | 8.092927 | 5.307873 | 2.318495 | — | — |
| Arrow export | 0.233817 | 0.223680 | 0.228062 | 0.237032 | 0.214507 | — | — |
| Execution through Arrow | 5.872275 | 10.490322 | 8.320990 | 5.544905 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.910231 | 10.529783 | 8.359085 | 5.582752 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.084550 | 10.703491 | 8.531585 | 5.756216 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014892 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158532 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174319 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037956 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.562054 | — | — | — |
| Other work inside `collect()` | 0.076404 | — | — | — |
| Public `collect()` | 5.638457 | 2.318495 | — | — |
| Arrow export | 0.233817 | 0.214507 | — | — |
| Execution through Arrow | 5.872275 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.910231 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.084550 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.399324 | 0.332927 | 1.066397 | 29.5% |
| Direct joins, outer joins and fanout | 22 | 1.012112 | 0.429731 | 0.582381 | 16.1% |
| Grouping and DISTINCT | 30 | 1.203421 | 0.638792 | 0.564629 | 15.6% |
| Wide scans | 4 | 0.656140 | 0.204993 | 0.451147 | 12.5% |
| Repeated inputs and subqueries | 9 | 0.631435 | 0.192092 | 0.439343 | 12.1% |
| Lookups and filters | 19 | 0.383712 | 0.158682 | 0.225030 | 6.2% |
| Decimal and conditional reductions | 2 | 0.208998 | 0.032820 | 0.176178 | 4.9% |
| Top-K | 9 | 0.351041 | 0.263112 | 0.087930 | 2.4% |
| Sets | 2 | 0.051450 | 0.036130 | 0.015320 | 0.4% |
| Windows | 1 | 0.012599 | 0.004359 | 0.008240 | 0.2% |
| **All common answers** | 109 | 5.910231 | 2.293637 | 3.616594 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.01% | 0.003932 | 1.947202 | 0.019073 | 0.001813 | 1.972021 |
| Joins | 24 | 24.03% | 0.003401 | 1.336325 | 0.014374 | 0.001542 | 1.355642 |
| Grouping | 24 | 15.88% | 0.007707 | 0.883325 | 0.013799 | 0.048230 | 0.953061 |
| Wide scans | 4 | 10.80% | 0.004904 | 0.600937 | 0.004474 | 0.045825 | 0.656140 |
| Top-K | 9 | 6.17% | 0.001111 | 0.343008 | 0.006167 | 0.000755 | 0.351041 |
| Distinct | 5 | 3.07% | 0.000634 | 0.170995 | 0.002613 | 0.000323 | 0.174564 |
| Filters | 10 | 2.52% | 0.001480 | 0.139927 | 0.005428 | 0.000607 | 0.147442 |
| Lookups | 9 | 1.41% | 0.014360 | 0.078573 | 0.008799 | 0.134538 | 0.236269 |
| Sets | 2 | 0.90% | 0.000285 | 0.049891 | 0.001151 | 0.000123 | 0.051450 |
| Windows | 1 | 0.21% | 0.000141 | 0.011871 | 0.000526 | 0.000061 | 0.012599 |
| **All common answers** | 109 | 100.00% | 0.037956 | 5.562054 | 0.076404 | 0.233817 | 5.910231 |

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
| Standard (80) | 3.543511 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.972021 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.394699 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.972021 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.355642 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.953061 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.656140 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.351041 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.236269 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.174564 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.147442 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.051450 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012599 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.972021 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.101827 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.069753 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.832224 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.394699 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.294230 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.245477 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.410201 | 6.367579 | -0.042622 |
| Including session setup | 6.583989 | 6.541897 | -0.042091 |

**Retain** on the SQL-through-Arrow total.
