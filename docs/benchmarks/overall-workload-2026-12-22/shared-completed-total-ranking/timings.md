## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014438 | 0.014538 | 0.014689 | 0.014501 |
| Context creation | 0.155301 | 0.156947 | 0.157384 | 0.157603 |
| Registration | 0.000895 | 0.000896 | 0.000895 | 0.000899 |
| Session setup | 0.170634 | 0.172381 | 0.172968 | 0.173003 |
| SQL declaration | 0.042579 | 0.045267 | 0.042949 | 0.043152 |
| Engine execution | 4.670771 | 7.984159 | 6.550408 | 4.088726 |
| Other work inside `collect()` | 0.083045 | 0.204315 | 0.074563 | 0.069425 |
| Public `collect()` | 4.753816 | 8.188473 | 6.624971 | 4.158151 |
| Arrow export | 0.274865 | 0.276424 | 0.275475 | 0.275929 |
| Execution through Arrow | 5.028681 | 8.464897 | 6.900446 | 4.434080 |
| **SQL through Arrow** | 5.071260 | 8.510164 | 6.943394 | 4.477233 |
| **With session setup** | 5.241894 | 8.682544 | 7.116362 | 4.650236 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077143 | 0.477929 | 0.317942 | 0.197733 |
| Filters | 10 | 0.130264 | 0.265773 | 0.158421 | 0.082331 |
| Grouping | 25 | 0.718554 | 1.143914 | 1.035849 | 0.679344 |
| Distinct | 5 | 0.058184 | 0.086471 | 0.060298 | 0.039040 |
| Top-K | 9 | 0.311435 | 0.576874 | 0.798834 | 0.307273 |
| Joins | 24 | 0.922822 | 2.072140 | 1.116251 | 0.826457 |
| Sets | 2 | 0.049905 | 0.055878 | 0.048570 | 0.029532 |
| Windows | 1 | 0.011827 | 0.042534 | 0.013602 | 0.014288 |
| Wide scans | 4 | 0.295186 | 0.000717 | 0.446340 | 0.132993 |
| TPC-H | 22 | 2.095451 | 3.261928 | 2.554301 | 1.779735 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.232449 | 0.651521 | 0.473982 | 0.353034 |
| Filters | 10 | 0.137618 | 0.280691 | 0.165313 | 0.088906 |
| Grouping | 25 | 0.788327 | 1.234828 | 1.106205 | 0.747515 |
| Distinct | 5 | 0.061570 | 0.093527 | 0.063327 | 0.042041 |
| Top-K | 9 | 0.319398 | 0.601884 | 0.805517 | 0.313258 |
| Joins | 24 | 0.941624 | 2.107694 | 1.133398 | 0.843068 |
| Sets | 2 | 0.051410 | 0.058809 | 0.049905 | 0.031389 |
| Windows | 1 | 0.012548 | 0.043966 | 0.014261 | 0.014928 |
| Wide scans | 4 | 0.351048 | 0.067158 | 0.498201 | 0.185327 |
| TPC-H | 22 | 2.175267 | 3.370086 | 2.633285 | 1.857767 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014438 | 0.014538 | 0.014689 | 0.014501 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155301 | 0.156947 | 0.157384 | 0.157603 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000895 | 0.000896 | 0.000895 | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170634 | 0.172381 | 0.172968 | 0.173003 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037823 | 0.040497 | 0.038178 | 0.038293 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.289228 | 7.464825 | 6.093430 | 3.725547 | — | — | — |
| Other work inside `collect()` | 0.079987 | 0.198888 | 0.071667 | 0.066570 | — | — | — |
| Public `collect()` | 4.369215 | 7.663713 | 6.165096 | 3.792117 | 2.318495 | — | — |
| Arrow export | 0.226885 | 0.229930 | 0.227640 | 0.227088 | 0.214507 | — | — |
| Execution through Arrow | 4.596100 | 7.893643 | 6.392736 | 4.019205 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.633923 | 7.934140 | 6.430914 | 4.057498 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.804557 | 8.106521 | 6.603881 | 4.230501 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014438 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155301 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170634 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037823 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.289228 | — | — | — |
| Other work inside `collect()` | 0.079987 | — | — | — |
| Public `collect()` | 4.369215 | 2.318495 | — | — |
| Arrow export | 0.226885 | 0.214507 | — | — |
| Execution through Arrow | 4.596100 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.633923 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.804557 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.194482 | 0.332927 | 0.861555 | 36.8% |
| Repeated inputs and subqueries | 9 | 0.522215 | 0.192092 | 0.330122 | 14.1% |
| Direct joins, outer joins and fanout | 22 | 0.746006 | 0.429731 | 0.316275 | 13.5% |
| Grouping and DISTINCT | 30 | 0.863461 | 0.638792 | 0.224669 | 9.6% |
| Lookups and filters | 19 | 0.370068 | 0.158682 | 0.211386 | 9.0% |
| Decimal and conditional reductions | 2 | 0.203287 | 0.032820 | 0.170467 | 7.3% |
| Wide scans | 4 | 0.351048 | 0.204993 | 0.146055 | 6.2% |
| Top-K | 9 | 0.319398 | 0.263112 | 0.056286 | 2.4% |
| Sets | 2 | 0.051410 | 0.036130 | 0.015280 | 0.7% |
| Windows | 1 | 0.012548 | 0.004359 | 0.008189 | 0.3% |
| **All common answers** | 109 | 4.633923 | 2.293637 | 2.340286 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.74% | 0.003972 | 1.747566 | 0.018972 | 0.001772 | 1.772282 |
| Joins | 24 | 21.51% | 0.003282 | 0.922822 | 0.013999 | 0.001521 | 0.941624 |
| Grouping | 24 | 15.97% | 0.007699 | 0.684896 | 0.014436 | 0.046943 | 0.753975 |
| Top-K | 9 | 7.26% | 0.001112 | 0.311435 | 0.006116 | 0.000736 | 0.319398 |
| Wide scans | 4 | 6.88% | 0.005179 | 0.295186 | 0.005386 | 0.045297 | 0.351048 |
| Filters | 10 | 3.04% | 0.001431 | 0.130264 | 0.005320 | 0.000604 | 0.137618 |
| Lookups | 9 | 1.80% | 0.014123 | 0.077143 | 0.011632 | 0.129551 | 0.232449 |
| Distinct | 5 | 1.36% | 0.000603 | 0.058184 | 0.002489 | 0.000294 | 0.061570 |
| Sets | 2 | 1.16% | 0.000277 | 0.049905 | 0.001115 | 0.000114 | 0.051410 |
| Windows | 1 | 0.28% | 0.000145 | 0.011827 | 0.000522 | 0.000054 | 0.012548 |
| **All common answers** | 109 | 100.00% | 0.037823 | 4.289228 | 0.079987 | 0.226885 | 4.633923 |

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
| Standard (80) | 2.543789 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.772282 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.317852 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.772282 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.941624 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.753975 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.351048 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.319398 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.232449 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137618 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061570 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051410 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012548 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.772282 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.837866 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.715269 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.515683 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.317852 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.261769 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213202 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.142991 | 5.071260 | -0.071731 |
| Including session setup | 5.316557 | 5.241894 | -0.074664 |

**Retain** on the SQL-through-Arrow total.
