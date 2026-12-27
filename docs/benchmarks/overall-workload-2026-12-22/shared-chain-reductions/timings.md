## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014494 | 0.014490 | 0.015458 | 0.015400 |
| Context creation | 0.156932 | 0.156464 | 0.163286 | 0.162763 |
| Registration | 0.000892 | 0.000907 | 0.000935 | 0.000973 |
| Session setup | 0.172318 | 0.171861 | 0.179679 | 0.179136 |
| SQL declaration | 0.042361 | 0.043933 | 0.046405 | 0.046474 |
| Engine execution | 7.189656 | 12.171219 | 11.404382 | 7.049991 |
| Other work inside `collect()` | 0.077413 | 0.192949 | 0.076416 | 0.067357 |
| Public `collect()` | 7.267070 | 12.364168 | 11.480798 | 7.117348 |
| Arrow export | 0.274833 | 0.270224 | 0.287436 | 0.292402 |
| Execution through Arrow | 7.541903 | 12.634392 | 11.768234 | 7.409750 |
| **SQL through Arrow** | 7.584264 | 12.678325 | 11.814639 | 7.456224 |
| **With session setup** | 7.756582 | 12.850186 | 11.994319 | 7.635360 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096811 | 0.554287 | 0.680384 | 0.267138 |
| Filters | 10 | 0.134937 | 0.241457 | 0.194090 | 0.089737 |
| Grouping | 25 | 1.181367 | 1.968465 | 1.745853 | 1.187770 |
| Distinct | 5 | 0.170463 | 0.184295 | 0.211853 | 0.159353 |
| Top-K | 9 | 0.558978 | 1.411349 | 1.825564 | 0.805734 |
| Joins | 24 | 1.330177 | 3.346908 | 1.911540 | 1.339702 |
| Sets | 2 | 0.147964 | 0.155370 | 0.149422 | 0.097576 |
| Windows | 1 | 0.039905 | 0.095174 | 0.042813 | 0.042728 |
| Wide scans | 4 | 0.604593 | 0.001060 | 0.807566 | 0.435667 |
| TPC-H | 22 | 2.924460 | 4.212854 | 3.835297 | 2.624586 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.249913 | 0.720824 | 0.837282 | 0.426681 |
| Filters | 10 | 0.142368 | 0.255972 | 0.201175 | 0.097031 |
| Grouping | 25 | 1.248380 | 2.050563 | 1.815284 | 1.258776 |
| Distinct | 5 | 0.173930 | 0.191683 | 0.216423 | 0.162810 |
| Top-K | 9 | 0.566901 | 1.434672 | 1.833045 | 0.812192 |
| Joins | 24 | 1.349183 | 3.382195 | 1.930841 | 1.358092 |
| Sets | 2 | 0.149442 | 0.158115 | 0.150938 | 0.098975 |
| Windows | 1 | 0.040615 | 0.096563 | 0.043541 | 0.043498 |
| Wide scans | 4 | 0.659998 | 0.064831 | 0.866056 | 0.490595 |
| TPC-H | 22 | 3.003534 | 4.322908 | 3.920056 | 2.707573 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014494 | 0.014490 | 0.015458 | 0.015400 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156932 | 0.156464 | 0.163286 | 0.162763 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000892 | 0.000907 | 0.000935 | 0.000973 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172318 | 0.171861 | 0.179679 | 0.179136 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037575 | 0.039232 | 0.041375 | 0.041148 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.785897 | 11.643212 | 10.882198 | 6.629572 | — | — | — |
| Other work inside `collect()` | 0.075347 | 0.188684 | 0.074342 | 0.065429 | — | — | — |
| Public `collect()` | 6.861244 | 11.831896 | 10.956540 | 6.695001 | 2.318495 | — | — |
| Arrow export | 0.226594 | 0.220041 | 0.234709 | 0.238982 | 0.214507 | — | — |
| Execution through Arrow | 7.087838 | 12.051937 | 11.191249 | 6.933983 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.125414 | 12.091169 | 11.232623 | 6.975131 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.297732 | 12.263030 | 11.412303 | 7.154267 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014494 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156932 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000892 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172318 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037575 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.785897 | — | — | — |
| Other work inside `collect()` | 0.075347 | — | — | — |
| Public `collect()` | 6.861244 | 2.318495 | — | — |
| Arrow export | 0.226594 | 0.214507 | — | — |
| Execution through Arrow | 7.087838 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.125414 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.297732 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.720236 | 0.332927 | 1.387309 | 28.7% |
| Grouping and DISTINCT | 30 | 1.473131 | 0.638792 | 0.834339 | 17.3% |
| Repeated inputs and subqueries | 9 | 0.844903 | 0.192092 | 0.652811 | 13.5% |
| Direct joins, outer joins and fanout | 22 | 1.055771 | 0.429731 | 0.626040 | 13.0% |
| Wide scans | 4 | 0.659998 | 0.204993 | 0.455005 | 9.4% |
| Top-K | 9 | 0.566901 | 0.263112 | 0.303790 | 6.3% |
| Lookups and filters | 19 | 0.392281 | 0.158682 | 0.233599 | 4.8% |
| Decimal and conditional reductions | 2 | 0.222135 | 0.032820 | 0.189316 | 3.9% |
| Sets | 2 | 0.149442 | 0.036130 | 0.113312 | 2.3% |
| Windows | 1 | 0.040615 | 0.004359 | 0.036256 | 0.8% |
| **All common answers** | 109 | 7.125414 | 2.293637 | 4.831777 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.64% | 0.003994 | 2.554287 | 0.018929 | 0.001782 | 2.578992 |
| Joins | 24 | 19.60% | 0.003286 | 1.330177 | 0.014186 | 0.001533 | 1.349183 |
| Grouping | 24 | 16.91% | 0.007577 | 1.147780 | 0.013556 | 0.045159 | 1.214072 |
| Wide scans | 4 | 8.91% | 0.004954 | 0.604593 | 0.004446 | 0.046005 | 0.659998 |
| Top-K | 9 | 8.24% | 0.001126 | 0.558978 | 0.006066 | 0.000731 | 0.566901 |
| Distinct | 5 | 2.51% | 0.000608 | 0.170463 | 0.002550 | 0.000309 | 0.173930 |
| Sets | 2 | 2.18% | 0.000262 | 0.147964 | 0.001090 | 0.000126 | 0.149442 |
| Filters | 10 | 1.99% | 0.001429 | 0.134937 | 0.005353 | 0.000648 | 0.142368 |
| Lookups | 9 | 1.43% | 0.014203 | 0.096811 | 0.008653 | 0.130245 | 0.249913 |
| Windows | 1 | 0.59% | 0.000136 | 0.039905 | 0.000519 | 0.000055 | 0.040615 |
| **All common answers** | 109 | 100.00% | 0.037575 | 6.785897 | 0.075347 | 0.226594 | 7.125414 |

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
| Standard (80) | 4.057447 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.578992 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.488975 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.578992 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.349183 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.214072 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.659998 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566901 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.249913 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.173930 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149442 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142368 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040615 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.578992 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.314854 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.095913 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.965844 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488975 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.356464 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.324372 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 7.904900 | 7.584264 | -0.320636 |
| Including session setup | 8.078607 | 7.756582 | -0.322025 |

**Retain** on the SQL-through-Arrow total.
