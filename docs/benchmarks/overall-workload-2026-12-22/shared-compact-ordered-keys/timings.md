## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014728 | 0.014554 | 0.014607 | 0.014593 |
| Context creation | 0.156490 | 0.156558 | 0.156186 | 0.156645 |
| Registration | 0.000901 | 0.000893 | 0.000895 | 0.000896 |
| Session setup | 0.172119 | 0.172005 | 0.171689 | 0.172134 |
| SQL declaration | 0.042855 | 0.044472 | 0.042704 | 0.042984 |
| Engine execution | 4.070853 | 6.894243 | 5.530144 | 3.523468 |
| Other work inside `collect()` | 0.084218 | 0.204235 | 0.073939 | 0.068467 |
| Public `collect()` | 4.155071 | 7.098479 | 5.604083 | 3.591935 |
| Arrow export | 0.271549 | 0.267504 | 0.267083 | 0.273864 |
| Execution through Arrow | 4.426620 | 7.365983 | 5.871166 | 3.865799 |
| **SQL through Arrow** | 4.469475 | 7.410456 | 5.913870 | 3.908782 |
| **With session setup** | 4.641593 | 7.582461 | 6.085558 | 4.080917 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076331 | 0.478413 | 0.319454 | 0.208956 |
| Filters | 10 | 0.130645 | 0.264598 | 0.159073 | 0.081288 |
| Grouping | 25 | 0.730145 | 1.160616 | 1.034807 | 0.684569 |
| Distinct | 5 | 0.058219 | 0.088416 | 0.060781 | 0.039506 |
| Top-K | 9 | 0.316420 | 0.570337 | 0.804952 | 0.314321 |
| Joins | 24 | 0.826528 | 1.526042 | 1.024469 | 0.762820 |
| Sets | 2 | 0.050801 | 0.055775 | 0.048027 | 0.029201 |
| Windows | 1 | 0.011888 | 0.043332 | 0.013518 | 0.014540 |
| Wide scans | 4 | 0.300504 | 0.000721 | 0.000420 | 0.141221 |
| TPC-H | 22 | 1.569371 | 2.705994 | 2.064643 | 1.247046 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.231806 | 0.648362 | 0.471522 | 0.365328 |
| Filters | 10 | 0.138289 | 0.279533 | 0.165811 | 0.087728 |
| Grouping | 25 | 0.800531 | 1.246145 | 1.100682 | 0.751397 |
| Distinct | 5 | 0.061691 | 0.095653 | 0.063787 | 0.042420 |
| Top-K | 9 | 0.324510 | 0.595266 | 0.811656 | 0.320266 |
| Joins | 24 | 0.845806 | 1.561763 | 1.041634 | 0.779313 |
| Sets | 2 | 0.052342 | 0.058782 | 0.049410 | 0.031063 |
| Windows | 1 | 0.012588 | 0.044790 | 0.014173 | 0.015199 |
| Wide scans | 4 | 0.353593 | 0.066527 | 0.052089 | 0.192755 |
| TPC-H | 22 | 1.648320 | 2.813636 | 2.143104 | 1.323313 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014728 | 0.014554 | 0.014607 | 0.014593 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156490 | 0.156558 | 0.156186 | 0.156645 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000901 | 0.000893 | 0.000895 | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172119 | 0.172005 | 0.171689 | 0.172134 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038117 | 0.039794 | 0.038006 | 0.037976 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.864324 | 6.591205 | 5.251444 | 3.330028 | — | — | — |
| Other work inside `collect()` | 0.081172 | 0.198930 | 0.071088 | 0.065729 | — | — | — |
| Public `collect()` | 3.945496 | 6.790134 | 5.322531 | 3.395758 | 2.318495 | — | — |
| Arrow export | 0.224720 | 0.220989 | 0.219706 | 0.226965 | 0.214507 | — | — |
| Execution through Arrow | 4.170216 | 7.011123 | 5.542238 | 3.622722 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.208332 | 7.050917 | 5.580244 | 3.660699 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.380451 | 7.222922 | 5.751933 | 3.832833 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014728 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156490 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000901 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172119 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038117 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.864324 | — | — | — |
| Other work inside `collect()` | 0.081172 | — | — | — |
| Public `collect()` | 3.945496 | 2.318495 | — | — |
| Arrow export | 0.224720 | 0.214507 | — | — |
| Execution through Arrow | 4.170216 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.208332 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.380451 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.862527 | 0.332927 | 0.529600 | 27.7% |
| Direct joins, outer joins and fanout | 22 | 0.736972 | 0.429731 | 0.307242 | 16.0% |
| Repeated inputs and subqueries | 9 | 0.462496 | 0.192092 | 0.270404 | 14.1% |
| Grouping and DISTINCT | 30 | 0.874557 | 0.638792 | 0.235765 | 12.3% |
| Lookups and filters | 19 | 0.370094 | 0.158682 | 0.211412 | 11.0% |
| Wide scans | 4 | 0.353593 | 0.204993 | 0.148600 | 7.8% |
| Decimal and conditional reductions | 2 | 0.158653 | 0.032820 | 0.125833 | 6.6% |
| Top-K | 9 | 0.324510 | 0.263112 | 0.061398 | 3.2% |
| Sets | 2 | 0.052342 | 0.036130 | 0.016212 | 0.8% |
| Windows | 1 | 0.012588 | 0.004359 | 0.008229 | 0.4% |
| **All common answers** | 109 | 4.208332 | 2.293637 | 1.914695 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.16% | 0.003964 | 1.397477 | 0.019278 | 0.001805 | 1.422524 |
| Joins | 24 | 21.39% | 0.003386 | 0.826528 | 0.014353 | 0.001538 | 0.845806 |
| Grouping | 24 | 18.00% | 0.007736 | 0.695511 | 0.014622 | 0.047315 | 0.765184 |
| Top-K | 9 | 8.19% | 0.001110 | 0.316420 | 0.006217 | 0.000762 | 0.324510 |
| Wide scans | 4 | 7.78% | 0.005046 | 0.300504 | 0.005418 | 0.042625 | 0.353593 |
| Filters | 10 | 3.38% | 0.001516 | 0.130645 | 0.005498 | 0.000629 | 0.138289 |
| Lookups | 9 | 1.98% | 0.014333 | 0.076331 | 0.011583 | 0.129559 | 0.231806 |
| Distinct | 5 | 1.51% | 0.000611 | 0.058219 | 0.002545 | 0.000316 | 0.061691 |
| Sets | 2 | 1.31% | 0.000282 | 0.050801 | 0.001142 | 0.000117 | 0.052342 |
| Windows | 1 | 0.31% | 0.000132 | 0.011888 | 0.000515 | 0.000052 | 0.012588 |
| **All common answers** | 109 | 100.00% | 0.038117 | 3.864324 | 0.081172 | 0.224720 | 4.208332 |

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
| Standard (80) | 2.455005 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.422524 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.330803 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.422524 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.845806 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.765184 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353593 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.324510 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.231806 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138289 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061691 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052342 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012588 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.422524 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.850024 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.609578 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.519918 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.330803 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263011 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.212474 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.451159 | 4.469475 | 0.018316 |
| Including session setup | 4.622379 | 4.641593 | 0.019214 |

**Drop** on the SQL-through-Arrow total.
