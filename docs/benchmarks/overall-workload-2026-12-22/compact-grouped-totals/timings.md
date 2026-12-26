## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015191 | 0.014703 | 0.014933 | 0.015978 |
| Context creation | 0.163132 | 0.160200 | 0.162220 | 0.170849 |
| Registration | 0.000926 | 0.000913 | 0.000957 | 0.000946 |
| Session setup | 0.179249 | 0.175817 | 0.178111 | 0.187773 |
| SQL declaration | 0.044494 | 0.045346 | 0.044480 | 0.046118 |
| Engine execution | 10.436613 | 18.891400 | 14.835162 | 10.213658 |
| Other work inside `collect()` | 0.080945 | 0.198652 | 0.071473 | 0.068632 |
| Public `collect()` | 10.517557 | 19.090052 | 14.906636 | 10.282290 |
| Arrow export | 0.276429 | 0.275956 | 0.283180 | 0.298810 |
| Execution through Arrow | 10.793986 | 19.366008 | 15.189815 | 10.581100 |
| **SQL through Arrow** | 10.838481 | 19.411354 | 15.234296 | 10.627219 |
| **With session setup** | 11.017730 | 19.587171 | 15.412406 | 10.814991 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.101023 | 0.558441 | 0.662251 | 0.288696 |
| Filters | 10 | 0.135437 | 0.238382 | 0.187772 | 0.089984 |
| Grouping | 25 | 1.194105 | 2.021097 | 1.758186 | 1.183954 |
| Distinct | 5 | 0.172447 | 0.186896 | 0.212307 | 0.159786 |
| Top-K | 9 | 0.579518 | 1.406187 | 1.819618 | 0.821688 |
| Joins | 24 | 1.346277 | 3.318392 | 1.862498 | 1.300003 |
| Sets | 2 | 0.152651 | 0.158002 | 0.140514 | 0.101633 |
| Windows | 1 | 0.041827 | 0.095326 | 0.042268 | 0.045604 |
| Wide scans | 4 | 0.621619 | 0.001103 | 0.790252 | 0.454201 |
| TPC-H | 22 | 6.091707 | 10.907576 | 7.359496 | 5.768110 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.254088 | 0.726848 | 0.815660 | 0.458876 |
| Filters | 10 | 0.143257 | 0.253418 | 0.194724 | 0.096967 |
| Grouping | 25 | 1.263222 | 2.106418 | 1.824346 | 1.250614 |
| Distinct | 5 | 0.176173 | 0.194550 | 0.215742 | 0.163028 |
| Top-K | 9 | 0.587946 | 1.430124 | 1.826601 | 0.828002 |
| Joins | 24 | 1.366617 | 3.355864 | 1.880704 | 1.317700 |
| Sets | 2 | 0.154263 | 0.160866 | 0.141910 | 0.103079 |
| Windows | 1 | 0.042637 | 0.096771 | 0.042980 | 0.046297 |
| Wide scans | 4 | 0.678650 | 0.066563 | 0.845086 | 0.509543 |
| TPC-H | 22 | 6.171628 | 11.019933 | 7.446544 | 5.853112 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015191 | 0.014703 | 0.014933 | 0.015978 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.163132 | 0.160200 | 0.162220 | 0.170849 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000926 | 0.000913 | 0.000957 | 0.000946 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.179249 | 0.175817 | 0.178111 | 0.187773 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039449 | 0.040398 | 0.039225 | 0.040720 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.829987 | 18.170399 | 14.111392 | 9.511031 | — | — | — |
| Other work inside `collect()` | 0.078796 | 0.194140 | 0.069393 | 0.066611 | — | — | — |
| Public `collect()` | 9.908783 | 18.364539 | 14.180785 | 9.577642 | 2.318495 | — | — |
| Arrow export | 0.228813 | 0.226352 | 0.228095 | 0.246248 | 0.214507 | — | — |
| Execution through Arrow | 10.137597 | 18.590891 | 14.408880 | 9.823891 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.177046 | 18.631289 | 14.448106 | 9.864611 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.356295 | 18.807106 | 14.626216 | 10.052384 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015191 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.163132 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000926 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.179249 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039449 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.829987 | — | — | — |
| Other work inside `collect()` | 0.078796 | — | — | — |
| Public `collect()` | 9.908783 | 2.318495 | — | — |
| Arrow export | 0.228813 | 0.214507 | — | — |
| Execution through Arrow | 10.137597 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.177046 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.356295 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.654783 | 0.332927 | 2.321857 | 29.5% |
| Repeated inputs and subqueries | 9 | 2.499239 | 0.192092 | 2.307147 | 29.3% |
| Direct joins, outer joins and fanout | 22 | 1.366152 | 0.429731 | 0.936421 | 11.9% |
| Grouping and DISTINCT | 30 | 1.490176 | 0.638792 | 0.851384 | 10.8% |
| Wide scans | 4 | 0.678650 | 0.204993 | 0.473657 | 6.0% |
| Top-K | 9 | 0.587946 | 0.263112 | 0.324834 | 4.1% |
| Decimal and conditional reductions | 2 | 0.305855 | 0.032820 | 0.273036 | 3.5% |
| Lookups and filters | 19 | 0.397345 | 0.158682 | 0.238663 | 3.0% |
| Sets | 2 | 0.154263 | 0.036130 | 0.118132 | 1.5% |
| Windows | 1 | 0.042637 | 0.004359 | 0.038278 | 0.5% |
| **All common answers** | 109 | 10.177046 | 2.293637 | 7.883409 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 56.15% | 0.004254 | 5.519173 | 0.019623 | 0.001977 | 5.545027 |
| Joins | 24 | 13.70% | 0.003603 | 1.346277 | 0.015023 | 0.001714 | 1.366617 |
| Grouping | 24 | 11.80% | 0.008009 | 1.160014 | 0.014054 | 0.046311 | 1.228388 |
| Wide scans | 4 | 6.32% | 0.005235 | 0.621619 | 0.004624 | 0.047171 | 0.678650 |
| Top-K | 9 | 5.90% | 0.001216 | 0.579518 | 0.006393 | 0.000818 | 0.587946 |
| Distinct | 5 | 1.75% | 0.000677 | 0.172447 | 0.002725 | 0.000324 | 0.176173 |
| Sets | 2 | 1.55% | 0.000305 | 0.152651 | 0.001175 | 0.000132 | 0.154263 |
| Filters | 10 | 1.38% | 0.001573 | 0.135437 | 0.005573 | 0.000674 | 0.143257 |
| Lookups | 9 | 1.03% | 0.014419 | 0.101023 | 0.009014 | 0.129632 | 0.254088 |
| Windows | 1 | 0.43% | 0.000157 | 0.041827 | 0.000592 | 0.000061 | 0.042637 |
| **All common answers** | 109 | 100.00% | 0.039449 | 9.829987 | 0.078796 | 0.228813 | 10.177046 |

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
| TPC-H (21) | 5.545027 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.132251 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.499768 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.545027 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.366617 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.228388 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.678650 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.587946 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.254088 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.176173 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.154263 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.143257 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042637 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.545027 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.332639 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.106070 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.999858 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.499768 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.360702 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.332983 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 11.157397 | 10.838481 | -0.318917 |
| Including session setup | 11.343067 | 11.017730 | -0.325337 |

**Retain** on the SQL-through-Arrow total.
