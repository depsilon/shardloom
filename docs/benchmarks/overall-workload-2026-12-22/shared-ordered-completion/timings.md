## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014852 | 0.014455 | 0.014582 | 0.014796 |
| Context creation | 0.158173 | 0.156311 | 0.156124 | 0.158722 |
| Registration | 0.000915 | 0.000888 | 0.000902 | 0.000919 |
| Session setup | 0.173941 | 0.171654 | 0.171608 | 0.174437 |
| SQL declaration | 0.042975 | 0.043919 | 0.042284 | 0.042439 |
| Engine execution | 5.934364 | 10.754395 | 8.781159 | 5.685635 |
| Other work inside `collect()` | 0.078223 | 0.194890 | 0.068201 | 0.063134 |
| Public `collect()` | 6.012587 | 10.949285 | 8.849360 | 5.748768 |
| Arrow export | 0.281783 | 0.275613 | 0.273547 | 0.279982 |
| Execution through Arrow | 6.294370 | 11.224897 | 9.122907 | 6.028751 |
| **SQL through Arrow** | 6.337345 | 11.268816 | 9.165191 | 6.071190 |
| **With session setup** | 6.511286 | 11.440470 | 9.336799 | 6.245627 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077535 | 0.454087 | 0.319065 | 0.211325 |
| Filters | 10 | 0.134957 | 0.238309 | 0.182704 | 0.086493 |
| Grouping | 25 | 0.907559 | 1.675743 | 1.469151 | 0.930237 |
| Distinct | 5 | 0.167794 | 0.182391 | 0.203599 | 0.153906 |
| Top-K | 9 | 0.352239 | 1.213868 | 1.128953 | 0.627176 |
| Joins | 24 | 1.326078 | 3.247760 | 1.821893 | 1.237950 |
| Sets | 2 | 0.051102 | 0.074337 | 0.052688 | 0.029678 |
| Windows | 1 | 0.012247 | 0.067701 | 0.013675 | 0.014295 |
| Wide scans | 4 | 0.594293 | 0.000733 | 0.777280 | 0.441685 |
| TPC-H | 22 | 2.310561 | 3.599466 | 2.812152 | 1.952890 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234345 | 0.624582 | 0.468570 | 0.368965 |
| Filters | 10 | 0.142489 | 0.253222 | 0.189506 | 0.093032 |
| Grouping | 25 | 0.975973 | 1.760630 | 1.535893 | 0.994097 |
| Distinct | 5 | 0.171261 | 0.189644 | 0.206658 | 0.156925 |
| Top-K | 9 | 0.360257 | 1.237617 | 1.135598 | 0.633135 |
| Joins | 24 | 1.345202 | 3.283884 | 1.839006 | 1.254540 |
| Sets | 2 | 0.052600 | 0.077207 | 0.054020 | 0.031543 |
| Windows | 1 | 0.013003 | 0.069097 | 0.014343 | 0.014941 |
| Wide scans | 4 | 0.652532 | 0.065362 | 0.830776 | 0.494897 |
| TPC-H | 22 | 2.389683 | 3.707573 | 2.890821 | 2.029116 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014852 | 0.014455 | 0.014582 | 0.014796 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158173 | 0.156311 | 0.156124 | 0.158722 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000915 | 0.000888 | 0.000902 | 0.000919 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173941 | 0.171654 | 0.171608 | 0.174437 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038038 | 0.039312 | 0.037469 | 0.037428 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.528935 | 10.233667 | 8.296680 | 5.282116 | — | — | — |
| Other work inside `collect()` | 0.076086 | 0.190532 | 0.066289 | 0.061241 | — | — | — |
| Public `collect()` | 5.605021 | 10.424198 | 8.362969 | 5.343358 | 2.318495 | — | — |
| Arrow export | 0.234083 | 0.227575 | 0.225004 | 0.232068 | 0.214507 | — | — |
| Execution through Arrow | 5.839104 | 10.651773 | 8.587973 | 5.575425 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.877141 | 10.691085 | 8.625443 | 5.612853 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.051082 | 10.862739 | 8.797051 | 5.787290 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014852 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158173 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000915 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173941 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038038 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.528935 | — | — | — |
| Other work inside `collect()` | 0.076086 | — | — | — |
| Public `collect()` | 5.605021 | 2.318495 | — | — |
| Arrow export | 0.234083 | 0.214507 | — | — |
| Execution through Arrow | 5.839104 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.877141 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.051082 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.393756 | 0.332927 | 1.060829 | 29.6% |
| Direct joins, outer joins and fanout | 22 | 1.001449 | 0.429731 | 0.571718 | 16.0% |
| Grouping and DISTINCT | 30 | 1.189133 | 0.638792 | 0.550342 | 15.4% |
| Wide scans | 4 | 0.652532 | 0.204993 | 0.447539 | 12.5% |
| Repeated inputs and subqueries | 9 | 0.628841 | 0.192092 | 0.436749 | 12.2% |
| Lookups and filters | 19 | 0.376833 | 0.158682 | 0.218151 | 6.1% |
| Decimal and conditional reductions | 2 | 0.208736 | 0.032820 | 0.175916 | 4.9% |
| Top-K | 9 | 0.360257 | 0.263112 | 0.097145 | 2.7% |
| Sets | 2 | 0.052600 | 0.036130 | 0.016470 | 0.5% |
| Windows | 1 | 0.013003 | 0.004359 | 0.008644 | 0.2% |
| **All common answers** | 109 | 5.877141 | 2.293637 | 3.583504 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.05% | 0.004000 | 1.938138 | 0.019274 | 0.001800 | 1.963212 |
| Joins | 24 | 23.98% | 0.003294 | 1.326078 | 0.014267 | 0.001563 | 1.345202 |
| Grouping | 24 | 15.82% | 0.007759 | 0.874553 | 0.013585 | 0.046344 | 0.942241 |
| Wide scans | 4 | 10.75% | 0.004911 | 0.594293 | 0.004471 | 0.048858 | 0.652532 |
| Top-K | 9 | 6.37% | 0.001110 | 0.352239 | 0.006156 | 0.000752 | 0.360257 |
| Distinct | 5 | 3.03% | 0.000604 | 0.167794 | 0.002547 | 0.000316 | 0.171261 |
| Filters | 10 | 2.44% | 0.001480 | 0.134957 | 0.005423 | 0.000629 | 0.142489 |
| Lookups | 9 | 1.40% | 0.014448 | 0.077535 | 0.008709 | 0.133652 | 0.234345 |
| Sets | 2 | 0.92% | 0.000277 | 0.051102 | 0.001106 | 0.000115 | 0.052600 |
| Windows | 1 | 0.22% | 0.000153 | 0.012247 | 0.000548 | 0.000055 | 0.013003 |
| **All common answers** | 109 | 100.00% | 0.038038 | 5.528935 | 0.076086 | 0.234083 | 5.877141 |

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
| Standard (80) | 3.522035 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.963212 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.391894 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.963212 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.345202 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.942241 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.652532 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.360257 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234345 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.171261 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142489 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.052600 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013003 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.963212 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.093082 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.065820 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.828510 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.391894 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.289285 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.245338 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.351976 | 6.337345 | -0.014631 |
| Including session setup | 6.524113 | 6.511286 | -0.012827 |

**Retain** on the SQL-through-Arrow total.
