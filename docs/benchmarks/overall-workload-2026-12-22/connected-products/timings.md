## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014777 | 0.014544 | 0.014660 | 0.014807 |
| Context creation | 0.156458 | 0.156090 | 0.155892 | 0.159013 |
| Registration | 0.000908 | 0.000909 | 0.000904 | 0.000919 |
| Session setup | 0.172143 | 0.171544 | 0.171457 | 0.174739 |
| SQL declaration | 0.042932 | 0.044073 | 0.042870 | 0.042876 |
| Engine execution | 18.854191 | 28.466313 | 24.979952 | 17.552848 |
| Other work inside `collect()` | 0.077458 | 0.195783 | 0.068795 | 0.062504 |
| Public `collect()` | 18.931649 | 28.662096 | 25.048747 | 17.615353 |
| Arrow export | 0.276359 | 0.266667 | 0.272842 | 0.273848 |
| Execution through Arrow | 19.208008 | 28.928763 | 25.321589 | 17.889201 |
| **SQL through Arrow** | 19.250940 | 28.972836 | 25.364459 | 17.932077 |
| **With session setup** | 19.423083 | 29.144380 | 25.535915 | 18.106816 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.100061 | 0.554002 | 0.818444 | 0.252511 |
| Filters | 10 | 0.134351 | 0.244687 | 0.251244 | 0.088297 |
| Grouping | 25 | 2.032915 | 2.999303 | 2.946050 | 2.035114 |
| Distinct | 5 | 0.573832 | 0.179283 | 0.706072 | 0.531161 |
| Top-K | 9 | 1.106386 | 1.418092 | 2.628319 | 0.822824 |
| Joins | 24 | 3.438950 | 4.964383 | 4.109474 | 3.249218 |
| Sets | 2 | 0.353543 | 0.157799 | 0.393534 | 0.282771 |
| Windows | 1 | 0.040647 | 0.092748 | 0.045513 | 0.043462 |
| Wide scans | 4 | 0.591185 | 0.001040 | 0.994474 | 0.427521 |
| TPC-H | 22 | 10.482321 | 17.854976 | 12.086828 | 9.819969 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.256864 | 0.721045 | 0.969108 | 0.406029 |
| Filters | 10 | 0.141814 | 0.259716 | 0.258161 | 0.094895 |
| Grouping | 25 | 2.099733 | 3.081859 | 3.011787 | 2.098774 |
| Distinct | 5 | 0.577352 | 0.186710 | 0.709264 | 0.534259 |
| Top-K | 9 | 1.114309 | 1.441830 | 2.635146 | 0.828992 |
| Joins | 24 | 3.457627 | 5.000478 | 4.126655 | 3.265686 |
| Sets | 2 | 0.355056 | 0.160672 | 0.394962 | 0.284064 |
| Windows | 1 | 0.041427 | 0.094186 | 0.046171 | 0.044137 |
| Wide scans | 4 | 0.645737 | 0.065147 | 1.049517 | 0.481315 |
| TPC-H | 22 | 10.561021 | 17.961194 | 12.163688 | 9.893927 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014777 | 0.014544 | 0.014660 | 0.014807 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156458 | 0.156090 | 0.155892 | 0.159013 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000908 | 0.000909 | 0.000904 | 0.000919 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172143 | 0.171544 | 0.171457 | 0.174739 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037999 | 0.039254 | 0.038241 | 0.038122 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.050071 | 27.502189 | 24.054676 | 16.729883 | — | — | — |
| Other work inside `collect()` | 0.075422 | 0.191491 | 0.066894 | 0.060683 | — | — | — |
| Public `collect()` | 18.125493 | 27.693680 | 24.121571 | 16.790567 | 2.318495 | — | — |
| Arrow export | 0.229014 | 0.222022 | 0.226071 | 0.227866 | 0.214507 | — | — |
| Execution through Arrow | 18.354508 | 27.915702 | 24.347641 | 17.018433 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 18.392506 | 27.954956 | 24.385883 | 17.056555 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 18.564649 | 28.126500 | 24.557339 | 17.231294 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014777 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156458 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172143 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037999 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.050071 | — | — | — |
| Other work inside `collect()` | 0.075422 | — | — | — |
| Public `collect()` | 18.125493 | 2.318495 | — | — |
| Arrow export | 0.229014 | 0.214507 | — | — |
| Execution through Arrow | 18.354508 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 18.392506 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 18.564649 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 53.80% | 0.004217 | 9.711563 | 0.019072 | 0.001794 | 9.736646 |
| Joins | 24 | 19.05% | 0.003325 | 3.438950 | 0.013869 | 0.001483 | 3.457627 |
| Grouping | 24 | 11.08% | 0.007664 | 1.999553 | 0.013592 | 0.044865 | 2.065674 |
| Top-K | 9 | 6.13% | 0.001128 | 1.106386 | 0.006072 | 0.000724 | 1.114309 |
| Wide scans | 4 | 3.28% | 0.004928 | 0.591185 | 0.004432 | 0.045191 | 0.645737 |
| Distinct | 5 | 3.18% | 0.000623 | 0.573832 | 0.002576 | 0.000321 | 0.577352 |
| Sets | 2 | 1.96% | 0.000275 | 0.353543 | 0.001112 | 0.000126 | 0.355056 |
| Filters | 10 | 0.74% | 0.001491 | 0.134351 | 0.005373 | 0.000599 | 0.141814 |
| Lookups | 9 | 0.55% | 0.014191 | 0.100061 | 0.008759 | 0.133853 | 0.256864 |
| Windows | 1 | 0.23% | 0.000156 | 0.040647 | 0.000564 | 0.000059 | 0.041427 |
| **All common answers** | 109 | 100.00% | 0.037999 | 18.050071 | 0.075422 | 0.229014 | 18.392506 |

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
| TPC-H (21) | 9.736646 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.697933 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.957927 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 9.736646 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.457627 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.065674 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.114309 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.645737 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.577352 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.355056 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.256864 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.141814 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041427 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 9.736646 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 2.948559 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.369439 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.500145 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.957927 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.442337 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.437453 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 18.993151 | 19.250940 | 0.257789 |
| Including session setup | 19.163215 | 19.423083 | 0.259868 |

**Drop** on the SQL-through-Arrow total.
