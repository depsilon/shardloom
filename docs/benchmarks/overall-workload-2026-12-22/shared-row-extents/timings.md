## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014675 | 0.014701 | 0.014649 | 0.014982 |
| Context creation | 0.159141 | 0.155759 | 0.157427 | 0.158369 |
| Registration | 0.000914 | 0.000888 | 0.000904 | 0.000915 |
| Session setup | 0.174730 | 0.171349 | 0.172980 | 0.174267 |
| SQL declaration | 0.042938 | 0.044185 | 0.042281 | 0.042831 |
| Engine execution | 5.413257 | 10.157588 | 7.743811 | 5.076443 |
| Other work inside `collect()` | 0.078452 | 0.193648 | 0.068587 | 0.063170 |
| Public `collect()` | 5.491709 | 10.351237 | 7.812398 | 5.139613 |
| Arrow export | 0.279907 | 0.270437 | 0.276515 | 0.280951 |
| Execution through Arrow | 5.771616 | 10.621674 | 8.088913 | 5.420563 |
| **SQL through Arrow** | 5.814554 | 10.665859 | 8.131194 | 5.463394 |
| **With session setup** | 5.989284 | 10.837207 | 8.304173 | 5.637661 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078657 | 0.448882 | 0.325185 | 0.210569 |
| Filters | 10 | 0.140044 | 0.246861 | 0.171293 | 0.087340 |
| Grouping | 25 | 0.745198 | 1.406221 | 1.159908 | 0.747426 |
| Distinct | 5 | 0.056092 | 0.120823 | 0.060239 | 0.034972 |
| Top-K | 9 | 0.326552 | 1.073776 | 1.057967 | 0.541291 |
| Joins | 24 | 1.271038 | 3.213932 | 1.511250 | 1.172715 |
| Sets | 2 | 0.050242 | 0.073782 | 0.050004 | 0.029483 |
| Windows | 1 | 0.012631 | 0.068037 | 0.013688 | 0.014995 |
| Wide scans | 4 | 0.511572 | 0.000708 | 0.707526 | 0.342029 |
| TPC-H | 22 | 2.221232 | 3.504566 | 2.686751 | 1.895623 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.232954 | 0.614456 | 0.474487 | 0.365334 |
| Filters | 10 | 0.147518 | 0.261764 | 0.177953 | 0.093796 |
| Grouping | 25 | 0.817406 | 1.489950 | 1.226502 | 0.813025 |
| Distinct | 5 | 0.059572 | 0.127760 | 0.063279 | 0.037880 |
| Top-K | 9 | 0.334567 | 1.097041 | 1.064596 | 0.547317 |
| Joins | 24 | 1.290174 | 3.249775 | 1.528445 | 1.189192 |
| Sets | 2 | 0.051788 | 0.076692 | 0.051346 | 0.031297 |
| Windows | 1 | 0.013389 | 0.069430 | 0.014320 | 0.015651 |
| Wide scans | 4 | 0.567047 | 0.064567 | 0.761569 | 0.396256 |
| TPC-H | 22 | 2.300140 | 3.614425 | 2.768696 | 1.973646 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014675 | 0.014701 | 0.014649 | 0.014982 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159141 | 0.155759 | 0.157427 | 0.158369 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000914 | 0.000888 | 0.000904 | 0.000915 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174730 | 0.171349 | 0.172980 | 0.174267 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037960 | 0.039468 | 0.037607 | 0.037802 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.034721 | 9.644109 | 7.267879 | 4.705655 | — | — | — |
| Other work inside `collect()` | 0.076375 | 0.189455 | 0.066664 | 0.061295 | — | — | — |
| Public `collect()` | 5.111096 | 9.833564 | 7.334544 | 4.766950 | 2.318495 | — | — |
| Arrow export | 0.232374 | 0.221453 | 0.224942 | 0.231440 | 0.214507 | — | — |
| Execution through Arrow | 5.343470 | 10.055017 | 7.559486 | 4.998390 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.381430 | 10.094485 | 7.597093 | 5.036193 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.556160 | 10.265833 | 7.770073 | 5.210460 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014675 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159141 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174730 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037960 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.034721 | — | — | — |
| Other work inside `collect()` | 0.076375 | — | — | — |
| Public `collect()` | 5.111096 | 2.318495 | — | — |
| Arrow export | 0.232374 | 0.214507 | — | — |
| Execution through Arrow | 5.343470 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.381430 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.556160 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.350708 | 0.332927 | 1.017782 | 33.0% |
| Direct joins, outer joins and fanout | 22 | 0.980131 | 0.429731 | 0.550400 | 17.8% |
| Repeated inputs and subqueries | 9 | 0.582723 | 0.192092 | 0.390631 | 12.7% |
| Wide scans | 4 | 0.567047 | 0.204993 | 0.362054 | 11.7% |
| Grouping and DISTINCT | 30 | 0.912163 | 0.638792 | 0.273371 | 8.9% |
| Lookups and filters | 19 | 0.380472 | 0.158682 | 0.221790 | 7.2% |
| Decimal and conditional reductions | 2 | 0.208442 | 0.032820 | 0.175622 | 5.7% |
| Top-K | 9 | 0.334567 | 0.263112 | 0.071455 | 2.3% |
| Sets | 2 | 0.051788 | 0.036130 | 0.015658 | 0.5% |
| Windows | 1 | 0.013389 | 0.004359 | 0.009030 | 0.3% |
| **All common answers** | 109 | 5.381430 | 2.293637 | 3.087793 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.25% | 0.003961 | 1.875404 | 0.019283 | 0.001783 | 1.900431 |
| Joins | 24 | 25.25% | 0.003332 | 1.271038 | 0.014300 | 0.001502 | 1.290174 |
| Grouping | 24 | 14.15% | 0.007635 | 0.712490 | 0.013608 | 0.050257 | 0.783990 |
| Wide scans | 4 | 10.16% | 0.004923 | 0.511572 | 0.004494 | 0.046059 | 0.567047 |
| Top-K | 9 | 6.49% | 0.001104 | 0.326552 | 0.006151 | 0.000760 | 0.334567 |
| Filters | 10 | 2.78% | 0.001469 | 0.140044 | 0.005390 | 0.000614 | 0.147518 |
| Lookups | 9 | 1.56% | 0.014486 | 0.078657 | 0.008890 | 0.130921 | 0.232954 |
| Distinct | 5 | 1.11% | 0.000623 | 0.056092 | 0.002558 | 0.000299 | 0.059572 |
| Sets | 2 | 1.00% | 0.000283 | 0.050242 | 0.001140 | 0.000123 | 0.051788 |
| Windows | 1 | 0.25% | 0.000143 | 0.012631 | 0.000561 | 0.000055 | 0.013389 |
| **All common answers** | 109 | 100.00% | 0.037960 | 5.034721 | 0.076375 | 0.232374 | 5.381430 |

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
| Standard (80) | 3.137469 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.900431 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.343529 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.900431 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.290174 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.783990 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.567047 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.334567 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.232954 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.147518 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.059572 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051788 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013389 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.900431 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.035546 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.886049 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.741565 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.343529 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.257453 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.216856 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.863162 | 5.814554 | -0.048608 |
| Including session setup | 6.038251 | 5.989284 | -0.048968 |

**Retain** on the SQL-through-Arrow total.
