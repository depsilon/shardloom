## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014565 | 0.014390 | 0.014458 | 0.014443 |
| Context creation | 0.156427 | 0.155509 | 0.155475 | 0.157004 |
| Registration | 0.000905 | 0.000889 | 0.000894 | 0.000898 |
| Session setup | 0.171898 | 0.170789 | 0.170827 | 0.172345 |
| SQL declaration | 0.043033 | 0.044375 | 0.042563 | 0.043205 |
| Engine execution | 13.540284 | 19.813240 | 17.636117 | 12.407885 |
| Other work inside `collect()` | 0.077670 | 0.192832 | 0.068324 | 0.062594 |
| Public `collect()` | 13.617953 | 20.006072 | 17.704440 | 12.470480 |
| Arrow export | 0.277175 | 0.275135 | 0.274765 | 0.280194 |
| Execution through Arrow | 13.895128 | 20.281207 | 17.979205 | 12.750673 |
| **SQL through Arrow** | 13.938162 | 20.325582 | 18.021769 | 12.793878 |
| **With session setup** | 14.110060 | 20.496371 | 18.192596 | 12.966223 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096595 | 0.540629 | 0.649402 | 0.245842 |
| Filters | 10 | 0.135487 | 0.239568 | 0.186907 | 0.086525 |
| Grouping | 25 | 1.329669 | 2.144658 | 1.813511 | 1.331852 |
| Distinct | 5 | 0.556905 | 0.178896 | 0.687165 | 0.549431 |
| Top-K | 9 | 1.115136 | 1.398917 | 1.807394 | 0.817926 |
| Joins | 24 | 1.355633 | 3.410551 | 1.885493 | 1.281634 |
| Sets | 2 | 0.358514 | 0.153753 | 0.345244 | 0.286640 |
| Windows | 1 | 0.039457 | 0.095473 | 0.040602 | 0.040506 |
| Wide scans | 4 | 0.605504 | 0.001064 | 0.796046 | 0.436092 |
| TPC-H | 22 | 7.947384 | 11.649732 | 9.424353 | 7.331437 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250252 | 0.706640 | 0.798475 | 0.398117 |
| Filters | 10 | 0.143088 | 0.254313 | 0.193553 | 0.093029 |
| Grouping | 25 | 1.396395 | 2.230674 | 1.877674 | 1.397708 |
| Distinct | 5 | 0.560455 | 0.186377 | 0.690349 | 0.552576 |
| Top-K | 9 | 1.123062 | 1.422633 | 1.814137 | 0.824048 |
| Joins | 24 | 1.374561 | 3.446305 | 1.902590 | 1.298073 |
| Sets | 2 | 0.360017 | 0.156504 | 0.346617 | 0.287996 |
| Windows | 1 | 0.040203 | 0.096853 | 0.041267 | 0.041213 |
| Wide scans | 4 | 0.659294 | 0.064790 | 0.850322 | 0.489204 |
| TPC-H | 22 | 8.030835 | 11.760494 | 9.506784 | 7.411914 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014565 | 0.014390 | 0.014458 | 0.014443 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156427 | 0.155509 | 0.155475 | 0.157004 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000905 | 0.000889 | 0.000894 | 0.000898 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171898 | 0.170789 | 0.170827 | 0.172345 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038204 | 0.039565 | 0.037795 | 0.038384 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.974520 | 19.123823 | 16.965150 | 11.827773 | — | — | — |
| Other work inside `collect()` | 0.075605 | 0.188562 | 0.066450 | 0.060765 | — | — | — |
| Public `collect()` | 13.050125 | 19.312384 | 17.031600 | 11.888538 | 2.318495 | — | — |
| Arrow export | 0.224980 | 0.224322 | 0.222491 | 0.227553 | 0.214507 | — | — |
| Execution through Arrow | 13.275105 | 19.536707 | 17.254092 | 12.116091 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.313309 | 19.576272 | 17.291886 | 12.154474 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.485207 | 19.747060 | 17.462713 | 12.326820 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014565 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156427 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171898 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038204 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.974520 | — | — | — |
| Other work inside `collect()` | 0.075605 | — | — | — |
| Public `collect()` | 13.050125 | 2.318495 | — | — |
| Arrow export | 0.224980 | 0.214507 | — | — |
| Execution through Arrow | 13.275105 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.313309 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.485207 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 57.16% | 0.004188 | 7.416268 | 0.019119 | 0.001781 | 7.441356 |
| Joins | 24 | 10.45% | 0.003312 | 1.355633 | 0.014129 | 0.001488 | 1.374561 |
| Grouping | 24 | 9.98% | 0.007645 | 1.295021 | 0.013401 | 0.044953 | 1.361020 |
| Top-K | 9 | 8.59% | 0.001131 | 1.115136 | 0.006089 | 0.000706 | 1.123062 |
| Wide scans | 4 | 4.67% | 0.004995 | 0.605504 | 0.004455 | 0.044340 | 0.659294 |
| Distinct | 5 | 4.29% | 0.000625 | 0.556905 | 0.002607 | 0.000319 | 0.560455 |
| Sets | 2 | 2.76% | 0.000263 | 0.358514 | 0.001113 | 0.000127 | 0.360017 |
| Filters | 10 | 1.04% | 0.001481 | 0.135487 | 0.005497 | 0.000623 | 0.143088 |
| Lookups | 9 | 0.74% | 0.014422 | 0.096595 | 0.008649 | 0.130586 | 0.250252 |
| Windows | 1 | 0.30% | 0.000143 | 0.039457 | 0.000546 | 0.000057 | 0.040203 |
| **All common answers** | 109 | 100.00% | 0.038204 | 12.974520 | 0.075605 | 0.224980 | 13.313309 |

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
| TPC-H (21) | 7.441356 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.228501 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.643452 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.441356 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.374561 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.361020 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.123062 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.659294 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.560455 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.360017 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.250252 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.143088 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040203 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.441356 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.705540 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.517913 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.112263 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.643452 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.446777 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.446008 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 13.865002 | 13.938162 | 0.073160 |
| Including session setup | 14.037781 | 14.110060 | 0.072279 |

**Drop** on the SQL-through-Arrow total.
