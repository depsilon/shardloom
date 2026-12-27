## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014661 | 0.014710 | 0.014776 | 0.014588 |
| Context creation | 0.156574 | 0.156384 | 0.157154 | 0.158626 |
| Registration | 0.000902 | 0.000892 | 0.000904 | 0.000910 |
| Session setup | 0.172137 | 0.171985 | 0.172833 | 0.174125 |
| SQL declaration | 0.042659 | 0.043569 | 0.042579 | 0.042988 |
| Engine execution | 5.953511 | 10.775948 | 8.794061 | 5.728272 |
| Other work inside `collect()` | 0.077999 | 0.194561 | 0.068897 | 0.063131 |
| Public `collect()` | 6.031510 | 10.970509 | 8.862958 | 5.791403 |
| Arrow export | 0.277807 | 0.272947 | 0.270755 | 0.281046 |
| Execution through Arrow | 6.309317 | 11.243456 | 9.133713 | 6.072449 |
| **SQL through Arrow** | 6.351976 | 11.287025 | 9.176292 | 6.115436 |
| **With session setup** | 6.524113 | 11.459010 | 9.349125 | 6.289561 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077555 | 0.446012 | 0.319047 | 0.215820 |
| Filters | 10 | 0.134329 | 0.243889 | 0.181428 | 0.085800 |
| Grouping | 25 | 0.916856 | 1.679372 | 1.471179 | 0.931967 |
| Distinct | 5 | 0.168002 | 0.181716 | 0.204267 | 0.154163 |
| Top-K | 9 | 0.350251 | 1.210254 | 1.137336 | 0.612619 |
| Joins | 24 | 1.327047 | 3.270541 | 1.825671 | 1.252273 |
| Sets | 2 | 0.050803 | 0.074239 | 0.055268 | 0.030151 |
| Windows | 1 | 0.012218 | 0.067727 | 0.013623 | 0.014251 |
| Wide scans | 4 | 0.603494 | 0.000728 | 0.767757 | 0.438432 |
| TPC-H | 22 | 2.312957 | 3.601470 | 2.818485 | 1.992795 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233914 | 0.614103 | 0.469097 | 0.373082 |
| Filters | 10 | 0.141947 | 0.258825 | 0.188158 | 0.092257 |
| Grouping | 25 | 0.983997 | 1.762324 | 1.535401 | 0.998412 |
| Distinct | 5 | 0.171478 | 0.189045 | 0.207345 | 0.157095 |
| Top-K | 9 | 0.358308 | 1.233917 | 1.144024 | 0.618549 |
| Joins | 24 | 1.345919 | 3.306630 | 1.842837 | 1.268904 |
| Sets | 2 | 0.052293 | 0.077038 | 0.056601 | 0.032037 |
| Windows | 1 | 0.012966 | 0.069138 | 0.014289 | 0.014864 |
| Wide scans | 4 | 0.658766 | 0.064694 | 0.821354 | 0.492031 |
| TPC-H | 22 | 2.392388 | 3.711312 | 2.897185 | 2.068205 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014661 | 0.014710 | 0.014776 | 0.014588 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156574 | 0.156384 | 0.157154 | 0.158626 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000902 | 0.000892 | 0.000904 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172137 | 0.171985 | 0.172833 | 0.174125 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037857 | 0.038860 | 0.037815 | 0.038116 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.549486 | 10.249729 | 8.307244 | 5.324916 | — | — | — |
| Other work inside `collect()` | 0.075893 | 0.190282 | 0.066970 | 0.061302 | — | — | — |
| Public `collect()` | 5.625379 | 10.440012 | 8.374215 | 5.386218 | 2.318495 | — | — |
| Arrow export | 0.229380 | 0.223324 | 0.222440 | 0.233740 | 0.214507 | — | — |
| Execution through Arrow | 5.854759 | 10.663336 | 8.596655 | 5.619957 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.892616 | 10.702195 | 8.634470 | 5.658073 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.064753 | 10.874181 | 8.807304 | 5.832198 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014661 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156574 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172137 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037857 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.549486 | — | — | — |
| Other work inside `collect()` | 0.075893 | — | — | — |
| Public `collect()` | 5.625379 | 2.318495 | — | — |
| Arrow export | 0.229380 | 0.214507 | — | — |
| Execution through Arrow | 5.854759 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.892616 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.064753 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.394989 | 0.332927 | 1.062063 | 29.5% |
| Direct joins, outer joins and fanout | 22 | 1.002699 | 0.429731 | 0.572968 | 15.9% |
| Grouping and DISTINCT | 30 | 1.197119 | 0.638792 | 0.558327 | 15.5% |
| Wide scans | 4 | 0.658766 | 0.204993 | 0.453773 | 12.6% |
| Repeated inputs and subqueries | 9 | 0.632083 | 0.192092 | 0.439991 | 12.2% |
| Lookups and filters | 19 | 0.375861 | 0.158682 | 0.217179 | 6.0% |
| Decimal and conditional reductions | 2 | 0.207532 | 0.032820 | 0.174712 | 4.9% |
| Top-K | 9 | 0.358308 | 0.263112 | 0.095196 | 2.6% |
| Sets | 2 | 0.052293 | 0.036130 | 0.016163 | 0.4% |
| Windows | 1 | 0.012966 | 0.004359 | 0.008607 | 0.2% |
| **All common answers** | 109 | 5.892616 | 2.293637 | 3.598979 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.00% | 0.003908 | 1.942195 | 0.019104 | 0.001811 | 1.967018 |
| Joins | 24 | 23.91% | 0.003310 | 1.327047 | 0.014052 | 0.001510 | 1.345919 |
| Grouping | 24 | 15.92% | 0.007772 | 0.883593 | 0.013542 | 0.045100 | 0.950008 |
| Wide scans | 4 | 10.87% | 0.004925 | 0.603494 | 0.004496 | 0.045851 | 0.658766 |
| Top-K | 9 | 6.31% | 0.001143 | 0.350251 | 0.006175 | 0.000739 | 0.358308 |
| Distinct | 5 | 3.03% | 0.000615 | 0.168002 | 0.002551 | 0.000311 | 0.171478 |
| Filters | 10 | 2.42% | 0.001511 | 0.134329 | 0.005469 | 0.000638 | 0.141947 |
| Lookups | 9 | 1.40% | 0.014269 | 0.077555 | 0.008860 | 0.133230 | 0.233914 |
| Sets | 2 | 0.92% | 0.000254 | 0.050803 | 0.001099 | 0.000137 | 0.052293 |
| Windows | 1 | 0.22% | 0.000149 | 0.012218 | 0.000545 | 0.000054 | 0.012966 |
| **All common answers** | 109 | 100.00% | 0.037857 | 5.549486 | 0.075893 | 0.229380 | 5.892616 |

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
| Standard (80) | 3.530274 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.967018 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.395325 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.967018 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.345919 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.950008 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.658766 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.358308 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233914 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.171478 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.141947 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.052293 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012966 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.967018 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.093542 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.063582 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.835253 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.395325 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.297466 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.240431 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.351414 | 6.351976 | 0.000562 |
| Including session setup | 6.523453 | 6.524113 | 0.000659 |

**Drop** on the SQL-through-Arrow total.
