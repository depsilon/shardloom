## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015152 | 0.014565 | 0.014596 | 0.014962 |
| Context creation | 0.160152 | 0.157737 | 0.156353 | 0.159392 |
| Registration | 0.000922 | 0.000923 | 0.000895 | 0.000905 |
| Session setup | 0.176226 | 0.173225 | 0.171844 | 0.175260 |
| SQL declaration | 0.043062 | 0.044140 | 0.042080 | 0.042704 |
| Engine execution | 9.411279 | 16.287677 | 13.639434 | 8.819483 |
| Other work inside `collect()` | 0.078238 | 0.192389 | 0.067346 | 0.062094 |
| Public `collect()` | 9.489517 | 16.480066 | 13.706781 | 8.881577 |
| Arrow export | 0.274192 | 0.271134 | 0.272141 | 0.271547 |
| Execution through Arrow | 9.763709 | 16.751200 | 13.978922 | 9.153124 |
| **SQL through Arrow** | 9.806771 | 16.795340 | 14.021001 | 9.195828 |
| **With session setup** | 9.982996 | 16.968565 | 14.192846 | 9.371088 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.099906 | 0.554183 | 0.650733 | 0.256117 |
| Filters | 10 | 0.133294 | 0.241796 | 0.184853 | 0.085654 |
| Grouping | 25 | 1.179097 | 1.982850 | 1.646341 | 1.142821 |
| Distinct | 5 | 0.156796 | 0.184490 | 0.192696 | 0.139654 |
| Top-K | 9 | 0.565701 | 1.398570 | 1.786029 | 0.803383 |
| Joins | 24 | 1.334465 | 3.289310 | 1.860453 | 1.264026 |
| Sets | 2 | 0.147660 | 0.154150 | 0.137155 | 0.089755 |
| Windows | 1 | 0.041899 | 0.096368 | 0.042105 | 0.043338 |
| Wide scans | 4 | 0.601955 | 0.001064 | 0.767525 | 0.426364 |
| TPC-H | 22 | 5.150505 | 8.384896 | 6.371544 | 4.568371 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.252885 | 0.718938 | 0.799458 | 0.403790 |
| Filters | 10 | 0.140726 | 0.256573 | 0.191467 | 0.092030 |
| Grouping | 25 | 1.246116 | 2.066850 | 1.710202 | 1.207234 |
| Distinct | 5 | 0.160295 | 0.191901 | 0.195760 | 0.142671 |
| Top-K | 9 | 0.573613 | 1.421989 | 1.792522 | 0.809357 |
| Joins | 24 | 1.353616 | 3.324780 | 1.877092 | 1.280553 |
| Sets | 2 | 0.149167 | 0.156970 | 0.138481 | 0.091025 |
| Windows | 1 | 0.042643 | 0.097772 | 0.042754 | 0.043977 |
| Wide scans | 4 | 0.657495 | 0.064729 | 0.821416 | 0.479368 |
| TPC-H | 22 | 5.230214 | 8.494838 | 6.451849 | 4.645824 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015152 | 0.014565 | 0.014596 | 0.014962 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160152 | 0.157737 | 0.156353 | 0.159392 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000922 | 0.000923 | 0.000895 | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.176226 | 0.173225 | 0.171844 | 0.175260 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037965 | 0.039236 | 0.037368 | 0.037717 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.003336 | 15.757823 | 13.147959 | 8.417405 | — | — | — |
| Other work inside `collect()` | 0.076041 | 0.188024 | 0.065413 | 0.060218 | — | — | — |
| Public `collect()` | 9.079377 | 15.945847 | 13.213372 | 8.477623 | 2.318495 | — | — |
| Arrow export | 0.225776 | 0.221367 | 0.221773 | 0.221957 | 0.214507 | — | — |
| Execution through Arrow | 9.305153 | 16.167214 | 13.435145 | 8.699579 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.343119 | 16.206450 | 13.472512 | 8.737296 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.519344 | 16.379675 | 13.644357 | 8.912555 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015152 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160152 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000922 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.176226 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037965 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.003336 | — | — | — |
| Other work inside `collect()` | 0.076041 | — | — | — |
| Public `collect()` | 9.079377 | 2.318495 | — | — |
| Arrow export | 0.225776 | 0.214507 | — | — |
| Execution through Arrow | 9.305153 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.343119 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.519344 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.505511 | 0.332927 | 2.172584 | 30.8% |
| Repeated inputs and subqueries | 9 | 2.175848 | 0.192092 | 1.983756 | 28.1% |
| Grouping and DISTINCT | 30 | 1.450872 | 0.638792 | 0.812080 | 11.5% |
| Direct joins, outer joins and fanout | 22 | 1.095379 | 0.429731 | 0.665648 | 9.4% |
| Wide scans | 4 | 0.657495 | 0.204993 | 0.452502 | 6.4% |
| Top-K | 9 | 0.573613 | 0.263112 | 0.310502 | 4.4% |
| Decimal and conditional reductions | 2 | 0.298980 | 0.032820 | 0.266160 | 3.8% |
| Lookups and filters | 19 | 0.393610 | 0.158682 | 0.234928 | 3.3% |
| Sets | 2 | 0.149167 | 0.036130 | 0.113037 | 1.6% |
| Windows | 1 | 0.042643 | 0.004359 | 0.038284 | 0.5% |
| **All common answers** | 109 | 9.343119 | 2.293637 | 7.049481 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 53.05% | 0.003963 | 4.776013 | 0.019008 | 0.001766 | 4.800751 |
| Joins | 24 | 14.82% | 0.003327 | 1.334465 | 0.014293 | 0.001531 | 1.353616 |
| Grouping | 24 | 12.72% | 0.007652 | 1.145647 | 0.013683 | 0.044945 | 1.211927 |
| Wide scans | 4 | 6.69% | 0.005031 | 0.601955 | 0.004508 | 0.046001 | 0.657495 |
| Top-K | 9 | 6.28% | 0.001104 | 0.565701 | 0.006072 | 0.000736 | 0.573613 |
| Distinct | 5 | 1.74% | 0.000632 | 0.156796 | 0.002576 | 0.000290 | 0.160295 |
| Sets | 2 | 1.64% | 0.000285 | 0.147660 | 0.001099 | 0.000123 | 0.149167 |
| Filters | 10 | 1.48% | 0.001479 | 0.133294 | 0.005352 | 0.000601 | 0.140726 |
| Lookups | 9 | 1.11% | 0.014347 | 0.099906 | 0.008903 | 0.129729 | 0.252885 |
| Windows | 1 | 0.47% | 0.000145 | 0.041899 | 0.000546 | 0.000053 | 0.042643 |
| **All common answers** | 109 | 100.00% | 0.037965 | 9.003336 | 0.076041 | 0.225776 | 9.343119 |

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
| TPC-H (21) | 4.800751 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.053261 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.489107 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 4.800751 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.353616 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.211927 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.657495 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.573613 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.252885 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.160295 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149167 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.140726 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042643 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 4.800751 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.313612 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.097235 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.972615 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.489107 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.345486 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.324313 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 9.773576 | 9.806771 | 0.033194 |
| Including session setup | 9.947878 | 9.982996 | 0.035119 |

**Drop** on the SQL-through-Arrow total.
