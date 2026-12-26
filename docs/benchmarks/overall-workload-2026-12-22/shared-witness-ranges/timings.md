## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014704 | 0.014668 | 0.014561 | 0.014658 |
| Context creation | 0.159215 | 0.156115 | 0.156014 | 0.158171 |
| Registration | 0.000923 | 0.000888 | 0.000889 | 0.000910 |
| Session setup | 0.174841 | 0.171671 | 0.171463 | 0.173738 |
| SQL declaration | 0.042904 | 0.044177 | 0.042352 | 0.042671 |
| Engine execution | 7.514381 | 13.010394 | 11.474111 | 7.011963 |
| Other work inside `collect()` | 0.078141 | 0.192221 | 0.067699 | 0.062516 |
| Public `collect()` | 7.592522 | 13.202615 | 11.541809 | 7.074479 |
| Arrow export | 0.273302 | 0.271622 | 0.269459 | 0.271143 |
| Execution through Arrow | 7.865824 | 13.474237 | 11.811268 | 7.345622 |
| **SQL through Arrow** | 7.908729 | 13.518414 | 11.853620 | 7.388293 |
| **With session setup** | 8.083570 | 13.690085 | 12.025084 | 7.562031 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097531 | 0.555527 | 0.652699 | 0.256908 |
| Filters | 10 | 0.134470 | 0.240737 | 0.183420 | 0.087784 |
| Grouping | 25 | 1.178219 | 1.972869 | 1.638095 | 1.144105 |
| Distinct | 5 | 0.169369 | 0.183484 | 0.203710 | 0.154096 |
| Top-K | 9 | 0.560220 | 1.404253 | 1.791072 | 0.795636 |
| Joins | 24 | 1.322841 | 3.339061 | 1.815415 | 1.270249 |
| Sets | 2 | 0.144647 | 0.154522 | 0.137236 | 0.090129 |
| Windows | 1 | 0.038849 | 0.094823 | 0.040802 | 0.041348 |
| Wide scans | 4 | 0.597280 | 0.001039 | 0.774057 | 0.431232 |
| TPC-H | 22 | 3.270954 | 5.064079 | 4.237605 | 2.740475 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250424 | 0.722903 | 0.801003 | 0.404941 |
| Filters | 10 | 0.142033 | 0.255468 | 0.189939 | 0.094308 |
| Grouping | 25 | 1.245073 | 2.055483 | 1.702357 | 1.207487 |
| Distinct | 5 | 0.172847 | 0.190808 | 0.206769 | 0.157133 |
| Top-K | 9 | 0.568189 | 1.427644 | 1.797685 | 0.801601 |
| Joins | 24 | 1.341952 | 3.374495 | 1.832444 | 1.286774 |
| Sets | 2 | 0.146130 | 0.157374 | 0.138593 | 0.091421 |
| Windows | 1 | 0.039585 | 0.096225 | 0.041437 | 0.041978 |
| Wide scans | 4 | 0.651081 | 0.064601 | 0.827545 | 0.484424 |
| TPC-H | 22 | 3.351415 | 5.173413 | 4.315849 | 2.818225 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014704 | 0.014668 | 0.014561 | 0.014658 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159215 | 0.156115 | 0.156014 | 0.158171 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000923 | 0.000888 | 0.000889 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174841 | 0.171671 | 0.171463 | 0.173738 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037819 | 0.039351 | 0.037527 | 0.037678 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.109566 | 12.482483 | 10.986593 | 6.608133 | — | — | — |
| Other work inside `collect()` | 0.075994 | 0.188013 | 0.065792 | 0.060675 | — | — | — |
| Public `collect()` | 7.185560 | 12.670497 | 11.052385 | 6.668808 | 2.318495 | — | — |
| Arrow export | 0.224230 | 0.222478 | 0.221282 | 0.221535 | 0.214507 | — | — |
| Execution through Arrow | 7.409790 | 12.892975 | 11.273668 | 6.890343 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.447609 | 12.932326 | 11.311195 | 6.928021 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.622450 | 13.103997 | 11.482658 | 7.101759 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014704 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159215 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000923 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174841 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037819 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.109566 | — | — | — |
| Other work inside `collect()` | 0.075994 | — | — | — |
| Public `collect()` | 7.185560 | 2.318495 | — | — |
| Arrow export | 0.224230 | 0.214507 | — | — |
| Execution through Arrow | 7.409790 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.447609 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.622450 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.984658 | 0.332927 | 1.651731 | 32.0% |
| Grouping and DISTINCT | 30 | 1.467070 | 0.638792 | 0.828278 | 16.1% |
| Repeated inputs and subqueries | 9 | 0.923432 | 0.192092 | 0.731339 | 14.2% |
| Direct joins, outer joins and fanout | 22 | 1.049149 | 0.429731 | 0.619418 | 12.0% |
| Wide scans | 4 | 0.651081 | 0.204993 | 0.446088 | 8.7% |
| Top-K | 9 | 0.568189 | 0.263112 | 0.305077 | 5.9% |
| Lookups and filters | 19 | 0.392457 | 0.158682 | 0.233775 | 4.5% |
| Decimal and conditional reductions | 2 | 0.225858 | 0.032820 | 0.193039 | 3.7% |
| Sets | 2 | 0.146130 | 0.036130 | 0.110000 | 2.1% |
| Windows | 1 | 0.039585 | 0.004359 | 0.035226 | 0.7% |
| **All common answers** | 109 | 7.447609 | 2.293637 | 5.153972 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.78% | 0.003970 | 2.899300 | 0.019107 | 0.001799 | 2.924177 |
| Joins | 24 | 18.61% | 0.003327 | 1.322841 | 0.014296 | 0.001489 | 1.341952 |
| Grouping | 24 | 16.11% | 0.007773 | 1.145058 | 0.013608 | 0.044753 | 1.211191 |
| Wide scans | 4 | 8.40% | 0.005000 | 0.597280 | 0.004487 | 0.044314 | 0.651081 |
| Top-K | 9 | 7.88% | 0.001122 | 0.560220 | 0.006105 | 0.000741 | 0.568189 |
| Distinct | 5 | 2.38% | 0.000613 | 0.169369 | 0.002564 | 0.000301 | 0.172847 |
| Sets | 2 | 2.03% | 0.000255 | 0.144647 | 0.001103 | 0.000126 | 0.146130 |
| Filters | 10 | 1.89% | 0.001460 | 0.134470 | 0.005457 | 0.000646 | 0.142033 |
| Lookups | 9 | 1.37% | 0.014156 | 0.097531 | 0.008735 | 0.130001 | 0.250424 |
| Windows | 1 | 0.55% | 0.000143 | 0.038849 | 0.000532 | 0.000061 | 0.039585 |
| **All common answers** | 109 | 100.00% | 0.037819 | 7.109566 | 0.075994 | 0.224230 | 7.447609 |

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
| Standard (80) | 4.037233 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.924177 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.486200 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.924177 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.341952 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.211191 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.651081 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.568189 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.250424 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172847 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.146130 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142033 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039585 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.924177 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.313268 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.088862 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.958184 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.486200 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.355337 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.321581 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 7.976965 | 7.908729 | -0.068236 |
| Including session setup | 8.151936 | 8.083570 | -0.068366 |

**Retain** on the SQL-through-Arrow total.
