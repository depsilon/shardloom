## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014765 | 0.014533 | 0.014874 | 0.014729 |
| Context creation | 0.157671 | 0.156144 | 0.155908 | 0.158688 |
| Registration | 0.000906 | 0.000897 | 0.000892 | 0.000900 |
| Session setup | 0.173342 | 0.171573 | 0.171673 | 0.174317 |
| SQL declaration | 0.042367 | 0.043923 | 0.042267 | 0.042456 |
| Engine execution | 10.673315 | 19.229231 | 15.118873 | 9.969840 |
| Other work inside `collect()` | 0.077507 | 0.193680 | 0.068198 | 0.062880 |
| Public `collect()` | 10.750822 | 19.422910 | 15.187071 | 10.032720 |
| Arrow export | 0.282070 | 0.270869 | 0.270694 | 0.281724 |
| Execution through Arrow | 11.032893 | 19.693779 | 15.457765 | 10.314444 |
| **SQL through Arrow** | 11.075259 | 19.737702 | 15.500033 | 10.356900 |
| **With session setup** | 11.248601 | 19.909276 | 15.671706 | 10.531217 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096779 | 0.554694 | 0.654004 | 0.254452 |
| Filters | 10 | 0.135153 | 0.241886 | 0.186245 | 0.086883 |
| Grouping | 25 | 1.181921 | 1.975540 | 1.648215 | 1.150521 |
| Distinct | 5 | 0.163803 | 0.183410 | 0.196295 | 0.146276 |
| Top-K | 9 | 0.561307 | 1.401354 | 1.806491 | 0.796491 |
| Joins | 24 | 1.341009 | 3.277559 | 1.851153 | 1.275743 |
| Sets | 2 | 0.167552 | 0.157014 | 0.155496 | 0.104900 |
| Windows | 1 | 0.039529 | 0.096499 | 0.040838 | 0.040581 |
| Wide scans | 4 | 0.592505 | 0.001087 | 0.778336 | 0.432435 |
| TPC-H | 22 | 6.393759 | 11.340189 | 7.801798 | 5.681557 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250445 | 0.721142 | 0.802858 | 0.406745 |
| Filters | 10 | 0.142707 | 0.256813 | 0.192904 | 0.093424 |
| Grouping | 25 | 1.252011 | 2.058228 | 1.712251 | 1.217793 |
| Distinct | 5 | 0.167312 | 0.190700 | 0.199374 | 0.149276 |
| Top-K | 9 | 0.569129 | 1.424857 | 1.813161 | 0.802496 |
| Joins | 24 | 1.359866 | 3.313460 | 1.868071 | 1.292202 |
| Sets | 2 | 0.169062 | 0.159774 | 0.156843 | 0.106175 |
| Windows | 1 | 0.040270 | 0.097897 | 0.041516 | 0.041223 |
| Wide scans | 4 | 0.647555 | 0.065575 | 0.832286 | 0.485839 |
| TPC-H | 22 | 6.476902 | 11.449256 | 7.880769 | 5.761728 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014765 | 0.014533 | 0.014874 | 0.014729 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157671 | 0.156144 | 0.155908 | 0.158688 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000906 | 0.000897 | 0.000892 | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173342 | 0.171573 | 0.171673 | 0.174317 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037369 | 0.039257 | 0.037579 | 0.037475 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.052876 | 18.458204 | 14.400789 | 9.333282 | — | — | — |
| Other work inside `collect()` | 0.075352 | 0.189481 | 0.066248 | 0.061033 | — | — | — |
| Public `collect()` | 10.128228 | 18.647685 | 14.467037 | 9.394315 | 2.318495 | — | — |
| Arrow export | 0.230159 | 0.221843 | 0.221808 | 0.229933 | 0.214507 | — | — |
| Execution through Arrow | 10.358387 | 18.869528 | 14.688845 | 9.624248 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.395756 | 18.908786 | 14.726424 | 9.661723 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.569098 | 19.080359 | 14.898097 | 9.836040 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014765 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157671 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173342 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037369 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.052876 | — | — | — |
| Other work inside `collect()` | 0.075352 | — | — | — |
| Public `collect()` | 10.128228 | 2.318495 | — | — |
| Arrow export | 0.230159 | 0.214507 | — | — |
| Execution through Arrow | 10.358387 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.395756 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.569098 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 57.77% | 0.004047 | 5.807721 | 0.018963 | 0.001790 | 5.832521 |
| Joins | 24 | 13.34% | 0.003243 | 1.341009 | 0.014052 | 0.001562 | 1.359866 |
| Grouping | 24 | 11.41% | 0.007491 | 1.147520 | 0.013533 | 0.048345 | 1.216889 |
| Wide scans | 4 | 5.89% | 0.004912 | 0.592505 | 0.004458 | 0.045680 | 0.647555 |
| Top-K | 9 | 5.58% | 0.001090 | 0.561307 | 0.006008 | 0.000725 | 0.569129 |
| Sets | 2 | 1.67% | 0.000285 | 0.167552 | 0.001105 | 0.000121 | 0.169062 |
| Distinct | 5 | 1.63% | 0.000657 | 0.163803 | 0.002552 | 0.000301 | 0.167312 |
| Filters | 10 | 1.34% | 0.001500 | 0.135153 | 0.005434 | 0.000620 | 0.142707 |
| Lookups | 9 | 0.96% | 0.013989 | 0.096779 | 0.008710 | 0.130968 | 0.250445 |
| Windows | 1 | 0.39% | 0.000156 | 0.039529 | 0.000536 | 0.000049 | 0.040270 |
| **All common answers** | 109 | 100.00% | 0.037369 | 10.052876 | 0.075352 | 0.230159 | 10.395756 |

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
| TPC-H (21) | 5.832521 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.074242 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.488994 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.832521 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.359866 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.216889 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.647555 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.569129 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.250445 | 0.194148 | 0.226643 | 0.143170 |
| Sets (2) | 0.169062 | 0.040427 | 0.061786 | 0.039111 |
| Distinct (5) | 0.167312 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142707 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040270 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.832521 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.313770 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.103804 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.954357 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488994 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.370620 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.331691 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 11.548547 | 11.075259 | -0.473288 |
| Including session setup | 11.723033 | 11.248601 | -0.474431 |

**Retain** on the SQL-through-Arrow total.
