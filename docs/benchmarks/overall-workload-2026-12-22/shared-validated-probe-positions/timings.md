# Informational timing observation

No performance decision was requested.

## ShardLoom by input on the same build

This is an informational observation. File preparation is separate.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017635 | 0.017532 | 0.017488 | 0.017506 |
| Context creation | 0.185826 | 0.185907 | 0.184852 | 0.184124 |
| Registration | 0.000900 | 0.000901 | 0.000902 | 0.000903 |
| Session setup | 0.204361 | 0.204340 | 0.203242 | 0.202533 |
| SQL declaration | 0.048745 | 0.049321 | 0.047203 | 0.047754 |
| Engine execution | 4.313643 | 7.092588 | 5.408897 | 6.964579 |
| Other work inside `collect()` | 0.152169 | 0.222768 | 0.135118 | 0.141285 |
| Public `collect()` | 4.465812 | 7.315356 | 5.544016 | 7.105864 |
| Arrow export | 0.346054 | 0.344584 | 0.344172 | 0.343147 |
| Execution through Arrow | 4.811867 | 7.659940 | 5.888188 | 7.449012 |
| **SQL through Arrow** | 4.860612 | 7.709261 | 5.935391 | 7.496766 |
| **With session setup** | 5.064973 | 7.913601 | 6.138633 | 7.699299 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.109293 | 0.565456 | 0.309743 | 0.928284 |
| Filters | 10 | 0.149786 | 0.289481 | 0.159524 | 0.243688 |
| Grouping | 25 | 0.784898 | 1.145770 | 1.019655 | 1.152865 |
| Distinct | 5 | 0.066344 | 0.087603 | 0.060796 | 0.093872 |
| Top-K | 9 | 0.375942 | 0.603165 | 0.793428 | 0.857295 |
| Joins | 24 | 0.853505 | 1.565735 | 0.935615 | 1.136561 |
| Sets | 2 | 0.057436 | 0.056423 | 0.047773 | 0.055084 |
| Windows | 1 | 0.012604 | 0.042364 | 0.013738 | 0.047833 |
| Wide scans | 4 | 0.240422 | 0.000773 | 0.000422 | 0.493867 |
| TPC-H | 22 | 1.663412 | 2.735818 | 2.068203 | 1.955231 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.312336 | 0.777096 | 0.509928 | 1.127947 |
| Filters | 10 | 0.164489 | 0.303679 | 0.169587 | 0.253270 |
| Grouping | 25 | 0.878803 | 1.244730 | 1.107739 | 1.239161 |
| Distinct | 5 | 0.071932 | 0.094562 | 0.065621 | 0.098350 |
| Top-K | 9 | 0.388015 | 0.626663 | 0.803079 | 0.868143 |
| Joins | 24 | 0.887291 | 1.610449 | 0.967440 | 1.168148 |
| Sets | 2 | 0.059818 | 0.059242 | 0.049774 | 0.071512 |
| Windows | 1 | 0.013791 | 0.044166 | 0.014717 | 0.048773 |
| Wide scans | 4 | 0.308706 | 0.079798 | 0.066276 | 0.558769 |
| TPC-H | 22 | 1.775431 | 2.868876 | 2.181229 | 2.062692 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.017635 | 0.017532 | 0.017488 | 0.017506 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.185826 | 0.185907 | 0.184852 | 0.184124 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000900 | 0.000901 | 0.000902 | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.204361 | 0.204340 | 0.203242 | 0.202533 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.043302 | 0.043922 | 0.041849 | 0.042349 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.114254 | 6.778661 | 5.149595 | 6.735688 | — | — | — |
| Other work inside `collect()` | 0.148141 | 0.216866 | 0.131323 | 0.137804 | — | — | — |
| Public `collect()` | 4.262395 | 6.995527 | 5.280918 | 6.873492 | 2.318495 | — | — |
| Arrow export | 0.285651 | 0.286080 | 0.284301 | 0.284105 | 0.214507 | — | — |
| Execution through Arrow | 4.548045 | 7.281607 | 5.565219 | 7.157597 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.591347 | 7.325529 | 5.607068 | 7.199946 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.795708 | 7.529870 | 5.810310 | 7.402479 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017635 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.185826 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.204361 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.043302 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.114254 | — | — | — |
| Other work inside `collect()` | 0.148141 | — | — | — |
| Public `collect()` | 4.262395 | 2.318495 | — | — |
| Arrow export | 0.285651 | 0.214507 | — | — |
| Execution through Arrow | 4.548045 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.591347 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.795708 | 2.863094 | 3.470457 | 3.330499 |

SQL through Arrow includes declaration, collection and export.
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
| Selective joins and late payloads | 11 | 0.942218 | 0.332927 | 0.609292 | 26.5% |
| Direct joins, outer joins and fanout | 22 | 0.806460 | 0.429731 | 0.376729 | 16.4% |
| Grouping and DISTINCT | 30 | 0.959138 | 0.638792 | 0.320347 | 13.9% |
| Lookups and filters | 19 | 0.476825 | 0.158682 | 0.318143 | 13.8% |
| Repeated inputs and subqueries | 9 | 0.499169 | 0.192092 | 0.307077 | 13.4% |
| Top-K | 9 | 0.388015 | 0.263112 | 0.124904 | 5.4% |
| Decimal and conditional reductions | 2 | 0.137207 | 0.032820 | 0.104387 | 4.5% |
| Wide scans | 4 | 0.308706 | 0.204993 | 0.103713 | 4.5% |
| Sets | 2 | 0.059818 | 0.036130 | 0.023688 | 1.0% |
| Windows | 1 | 0.013791 | 0.004359 | 0.009431 | 0.4% |
| **All common answers** | 109 | 4.591347 | 2.293637 | 2.297710 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.47% | 0.004496 | 1.500380 | 0.036891 | 0.001916 | 1.543684 |
| Joins | 24 | 20.75% | 0.003447 | 0.853505 | 0.028739 | 0.001600 | 0.887291 |
| Grouping | 24 | 18.19% | 0.008445 | 0.748541 | 0.024412 | 0.059888 | 0.841285 |
| Top-K | 9 | 9.14% | 0.001132 | 0.375942 | 0.010177 | 0.000764 | 0.388015 |
| Wide scans | 4 | 5.84% | 0.005701 | 0.240422 | 0.007322 | 0.055261 | 0.308706 |
| Filters | 10 | 3.64% | 0.001627 | 0.149786 | 0.012451 | 0.000625 | 0.164489 |
| Lookups | 9 | 2.66% | 0.017359 | 0.109293 | 0.020581 | 0.165103 | 0.312336 |
| Distinct | 5 | 1.61% | 0.000639 | 0.066344 | 0.004639 | 0.000310 | 0.071932 |
| Sets | 2 | 1.40% | 0.000296 | 0.057436 | 0.001959 | 0.000127 | 0.059818 |
| Windows | 1 | 0.31% | 0.000159 | 0.012604 | 0.000971 | 0.000057 | 0.013791 |
| **All common answers** | 109 | 100.00% | 0.043302 | 4.114254 | 0.148141 | 0.285651 | 4.591347 |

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
| Standard (80) | 2.666407 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.543684 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.381256 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.543684 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.887291 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.841285 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 0.388015 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.312336 | 0.194148 | 0.226643 | 0.143170 |
| Wide scans (4) | 0.308706 | 0.245560 | 0.386887 | 0.254965 |
| Filters (10) | 0.164489 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.071932 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.059818 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013791 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.543684 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.988273 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.629387 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.519175 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.381256 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.289612 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.239961 | 0.098949 | 0.128492 | 0.108228 |

## Supplied Linux run

| Sum of SQL-through-Arrow medians in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 23.812932 | 4.838432 | 5.287766 | 5.654170 |
| Constrained (8) | 3.318697 | 1.022512 | 1.080204 | 1.236675 |
| TPC-H (1) | 1.291782 | 0.037937 | 0.045815 | 0.059169 |
| All (89) | 28.423411 | 5.898881 | 6.413785 | 6.950014 |
