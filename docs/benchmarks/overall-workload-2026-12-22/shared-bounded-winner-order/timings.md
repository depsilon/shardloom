## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014577 | 0.014672 | 0.014606 | 0.014668 |
| Context creation | 0.156183 | 0.156239 | 0.155766 | 0.156476 |
| Registration | 0.000895 | 0.000886 | 0.000894 | 0.000902 |
| Session setup | 0.171655 | 0.171796 | 0.171266 | 0.172046 |
| SQL declaration | 0.043089 | 0.044805 | 0.043097 | 0.042625 |
| Engine execution | 4.529308 | 7.914111 | 6.410062 | 3.931380 |
| Other work inside `collect()` | 0.084048 | 0.203964 | 0.074332 | 0.068892 |
| Public `collect()` | 4.613356 | 8.118075 | 6.484394 | 4.000271 |
| Arrow export | 0.272926 | 0.269798 | 0.268361 | 0.274928 |
| Execution through Arrow | 4.886282 | 8.387872 | 6.752755 | 4.275199 |
| **SQL through Arrow** | 4.929371 | 8.432677 | 6.795852 | 4.317824 |
| **With session setup** | 5.101025 | 8.604473 | 6.967118 | 4.489870 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077421 | 0.483828 | 0.322530 | 0.209602 |
| Filters | 10 | 0.129435 | 0.269353 | 0.159526 | 0.082044 |
| Grouping | 25 | 0.720765 | 1.165376 | 1.025838 | 0.677979 |
| Distinct | 5 | 0.059387 | 0.088529 | 0.061829 | 0.038794 |
| Top-K | 9 | 0.304717 | 0.561866 | 0.784024 | 0.285681 |
| Joins | 24 | 0.928385 | 2.121328 | 1.124843 | 0.825762 |
| Sets | 2 | 0.049911 | 0.057663 | 0.048386 | 0.028523 |
| Windows | 1 | 0.010577 | 0.043419 | 0.012507 | 0.012884 |
| Wide scans | 4 | 0.298134 | 0.000700 | 0.453472 | 0.138436 |
| TPC-H | 22 | 1.950576 | 3.122049 | 2.417107 | 1.631674 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234253 | 0.654376 | 0.474509 | 0.365161 |
| Filters | 10 | 0.136926 | 0.284082 | 0.166289 | 0.088597 |
| Grouping | 25 | 0.790791 | 1.252029 | 1.093494 | 0.746145 |
| Distinct | 5 | 0.062853 | 0.095589 | 0.064876 | 0.041745 |
| Top-K | 9 | 0.312736 | 0.586671 | 0.790775 | 0.291691 |
| Joins | 24 | 0.947435 | 2.157196 | 1.141873 | 0.842340 |
| Sets | 2 | 0.051459 | 0.060507 | 0.049741 | 0.030370 |
| Windows | 1 | 0.011296 | 0.044752 | 0.013133 | 0.013534 |
| Wide scans | 4 | 0.351609 | 0.067021 | 0.504938 | 0.189983 |
| TPC-H | 22 | 2.030013 | 3.230454 | 2.496224 | 1.708258 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014577 | 0.014672 | 0.014606 | 0.014668 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156183 | 0.156239 | 0.155766 | 0.156476 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000895 | 0.000886 | 0.000894 | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171655 | 0.171796 | 0.171266 | 0.172046 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038319 | 0.039974 | 0.038309 | 0.037613 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.218437 | 7.460586 | 6.025452 | 3.640960 | — | — | — |
| Other work inside `collect()` | 0.080999 | 0.198653 | 0.071422 | 0.066151 | — | — | — |
| Public `collect()` | 4.299436 | 7.659239 | 6.096874 | 3.707112 | 2.318495 | — | — |
| Arrow export | 0.225418 | 0.223167 | 0.220527 | 0.227286 | 0.214507 | — | — |
| Execution through Arrow | 4.524854 | 7.882406 | 6.317402 | 3.934398 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.563174 | 7.922380 | 6.355711 | 3.972010 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.734828 | 8.094176 | 6.526976 | 4.144056 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014577 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156183 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171655 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038319 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.218437 | — | — | — |
| Other work inside `collect()` | 0.080999 | — | — | — |
| Public `collect()` | 4.299436 | 2.318495 | — | — |
| Arrow export | 0.225418 | 0.214507 | — | — |
| Execution through Arrow | 4.524854 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.563174 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.734828 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.179421 | 0.332927 | 0.846494 | 37.3% |
| Repeated inputs and subqueries | 9 | 0.512901 | 0.192092 | 0.320809 | 14.1% |
| Direct joins, outer joins and fanout | 22 | 0.748722 | 0.429731 | 0.318991 | 14.1% |
| Grouping and DISTINCT | 30 | 0.867663 | 0.638792 | 0.228872 | 10.1% |
| Lookups and filters | 19 | 0.371179 | 0.158682 | 0.212497 | 9.4% |
| Wide scans | 4 | 0.351609 | 0.204993 | 0.146616 | 6.5% |
| Decimal and conditional reductions | 2 | 0.156187 | 0.032820 | 0.123368 | 5.4% |
| Top-K | 9 | 0.312736 | 0.263112 | 0.049624 | 2.2% |
| Sets | 2 | 0.051459 | 0.036130 | 0.015328 | 0.7% |
| Windows | 1 | 0.011296 | 0.004359 | 0.006937 | 0.3% |
| **All common answers** | 109 | 4.563174 | 2.293637 | 2.269537 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.66% | 0.003945 | 1.673086 | 0.019076 | 0.001809 | 1.697917 |
| Joins | 24 | 22.01% | 0.003279 | 0.928385 | 0.014251 | 0.001521 | 0.947435 |
| Grouping | 24 | 16.29% | 0.007710 | 0.687383 | 0.014732 | 0.046864 | 0.756690 |
| Top-K | 9 | 7.22% | 0.001101 | 0.304717 | 0.006187 | 0.000731 | 0.312736 |
| Wide scans | 4 | 7.07% | 0.005061 | 0.298134 | 0.005484 | 0.042929 | 0.351609 |
| Filters | 10 | 3.07% | 0.001449 | 0.129435 | 0.005425 | 0.000617 | 0.136926 |
| Lookups | 9 | 1.84% | 0.014750 | 0.077421 | 0.011612 | 0.130470 | 0.234253 |
| Distinct | 5 | 1.41% | 0.000605 | 0.059387 | 0.002563 | 0.000298 | 0.062853 |
| Sets | 2 | 1.18% | 0.000279 | 0.049911 | 0.001142 | 0.000126 | 0.051459 |
| Windows | 1 | 0.25% | 0.000140 | 0.010577 | 0.000527 | 0.000053 | 0.011296 |
| **All common answers** | 109 | 100.00% | 0.038319 | 4.218437 | 0.080999 | 0.225418 | 4.563174 |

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
| Standard (80) | 2.547600 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.697917 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.317656 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.697917 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.947435 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.756690 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.351609 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.312736 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234253 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.136926 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062853 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051459 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.011296 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.697917 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.839780 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.721104 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.514023 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.317656 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.258617 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214075 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.902397 | 4.929371 | 0.026973 |
| Including session setup | 5.072651 | 5.101025 | 0.028374 |

**Drop** on the SQL-through-Arrow total.
