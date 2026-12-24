## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014692 | 0.014372 | 0.014688 | 0.014569 |
| Context creation | 0.159450 | 0.155572 | 0.157178 | 0.157397 |
| Registration | 0.000918 | 0.000891 | 0.000915 | 0.000903 |
| Session setup | 0.175060 | 0.170836 | 0.172781 | 0.172869 |
| SQL declaration | 0.042960 | 0.043545 | 0.042477 | 0.043155 |
| Engine execution | 11.757541 | 19.169428 | 16.342264 | 11.071732 |
| Other work inside `collect()` | 0.078055 | 0.193966 | 0.067772 | 0.062176 |
| Public `collect()` | 11.835596 | 19.363394 | 16.410035 | 11.133907 |
| Arrow export | 0.276596 | 0.272569 | 0.274820 | 0.275994 |
| Execution through Arrow | 12.112191 | 19.635963 | 16.684855 | 11.409901 |
| **SQL through Arrow** | 12.155151 | 19.679508 | 16.727333 | 11.453056 |
| **With session setup** | 12.330211 | 19.850344 | 16.900114 | 11.625926 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098536 | 0.550497 | 0.655355 | 0.250894 |
| Filters | 10 | 0.135211 | 0.241364 | 0.186489 | 0.087933 |
| Grouping | 25 | 1.178528 | 1.993288 | 1.658049 | 1.158798 |
| Distinct | 5 | 0.164335 | 0.184110 | 0.198263 | 0.148821 |
| Top-K | 9 | 0.560633 | 1.387131 | 1.803751 | 0.789760 |
| Joins | 24 | 1.334619 | 3.360315 | 1.861427 | 1.266119 |
| Sets | 2 | 0.356414 | 0.157092 | 0.340101 | 0.282511 |
| Windows | 1 | 0.039446 | 0.096346 | 0.041487 | 0.041759 |
| Wide scans | 4 | 0.597578 | 0.001019 | 0.783970 | 0.431921 |
| TPC-H | 22 | 7.292241 | 11.198266 | 8.813373 | 6.613216 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.253024 | 0.715629 | 0.806116 | 0.402851 |
| Filters | 10 | 0.142987 | 0.256346 | 0.193204 | 0.094514 |
| Grouping | 25 | 1.245745 | 2.078764 | 1.724048 | 1.223505 |
| Distinct | 5 | 0.167763 | 0.191589 | 0.201398 | 0.151859 |
| Top-K | 9 | 0.568454 | 1.410447 | 1.810336 | 0.795702 |
| Joins | 24 | 1.353709 | 3.396190 | 1.878300 | 1.282477 |
| Sets | 2 | 0.357964 | 0.159889 | 0.341499 | 0.283903 |
| Windows | 1 | 0.040187 | 0.097749 | 0.042098 | 0.042392 |
| Wide scans | 4 | 0.652582 | 0.064704 | 0.837923 | 0.485286 |
| TPC-H | 22 | 7.372736 | 11.308201 | 8.892411 | 6.690569 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014692 | 0.014372 | 0.014688 | 0.014569 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159450 | 0.155572 | 0.157178 | 0.157397 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000918 | 0.000891 | 0.000915 | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175060 | 0.170836 | 0.172781 | 0.172869 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038000 | 0.038884 | 0.037831 | 0.038092 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 11.135367 | 18.421600 | 15.612297 | 10.433148 | — | — | — |
| Other work inside `collect()` | 0.075878 | 0.189618 | 0.065862 | 0.060284 | — | — | — |
| Public `collect()` | 11.211245 | 18.611218 | 15.678158 | 10.493431 | 2.318495 | — | — |
| Arrow export | 0.227392 | 0.223268 | 0.225563 | 0.226880 | 0.214507 | — | — |
| Execution through Arrow | 11.438637 | 18.834486 | 15.903721 | 10.720312 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.476637 | 18.873369 | 15.941552 | 10.758403 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.651698 | 19.044205 | 16.114333 | 10.931273 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014692 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159450 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000918 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175060 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038000 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 11.135367 | — | — | — |
| Other work inside `collect()` | 0.075878 | — | — | — |
| Public `collect()` | 11.211245 | 2.318495 | — | — |
| Arrow export | 0.227392 | 0.214507 | — | — |
| Execution through Arrow | 11.438637 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.476637 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.651698 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 60.20% | 0.004192 | 6.704001 | 0.018893 | 0.001811 | 6.728897 |
| Joins | 24 | 11.99% | 0.003306 | 1.334619 | 0.014248 | 0.001535 | 1.353709 |
| Grouping | 24 | 10.28% | 0.007604 | 1.144594 | 0.013646 | 0.045226 | 1.211071 |
| Wide scans | 4 | 5.37% | 0.004966 | 0.597578 | 0.004452 | 0.045586 | 0.652582 |
| Top-K | 9 | 5.03% | 0.001079 | 0.560633 | 0.006024 | 0.000719 | 0.568454 |
| Sets | 2 | 3.20% | 0.000294 | 0.356414 | 0.001125 | 0.000130 | 0.357964 |
| Distinct | 5 | 1.48% | 0.000590 | 0.164335 | 0.002529 | 0.000309 | 0.167763 |
| Filters | 10 | 1.21% | 0.001545 | 0.135211 | 0.005603 | 0.000628 | 0.142987 |
| Lookups | 9 | 0.88% | 0.014282 | 0.098536 | 0.008819 | 0.131387 | 0.253024 |
| Windows | 1 | 0.35% | 0.000141 | 0.039446 | 0.000540 | 0.000060 | 0.040187 |
| **All common answers** | 109 | 100.00% | 0.038000 | 11.135367 | 0.075878 | 0.227392 | 11.476637 |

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
| TPC-H (21) | 6.728897 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.260680 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.487061 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 6.728897 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.353709 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.211071 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.652582 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.568454 | 0.259313 | 0.410632 | 0.390498 |
| Sets (2) | 0.357964 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.253024 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.167763 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142987 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040187 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 6.728897 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.313758 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.097347 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.961025 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.487061 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.444365 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.444184 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 12.109383 | 12.155151 | 0.045768 |
| Including session setup | 12.282579 | 12.330211 | 0.047632 |

**Drop** on the SQL-through-Arrow total.
