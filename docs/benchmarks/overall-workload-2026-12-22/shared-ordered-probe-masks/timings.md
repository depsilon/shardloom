## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014547 | 0.014714 | 0.014707 | 0.014693 |
| Context creation | 0.156532 | 0.157015 | 0.156565 | 0.157174 |
| Registration | 0.000896 | 0.000902 | 0.000890 | 0.000894 |
| Session setup | 0.171975 | 0.172631 | 0.172162 | 0.172761 |
| SQL declaration | 0.043239 | 0.045074 | 0.043160 | 0.042655 |
| Engine execution | 4.060591 | 6.877602 | 5.490576 | 3.478056 |
| Other work inside `collect()` | 0.084297 | 0.206281 | 0.074824 | 0.069106 |
| Public `collect()` | 4.144888 | 7.083883 | 5.565400 | 3.547161 |
| Arrow export | 0.274879 | 0.271204 | 0.275031 | 0.281073 |
| Execution through Arrow | 4.419767 | 7.355087 | 5.840430 | 3.828234 |
| **SQL through Arrow** | 4.463006 | 7.400161 | 5.883591 | 3.870889 |
| **With session setup** | 4.634981 | 7.572791 | 6.055753 | 4.043650 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077802 | 0.500039 | 0.320239 | 0.205129 |
| Filters | 10 | 0.130744 | 0.267889 | 0.159889 | 0.082242 |
| Grouping | 25 | 0.729415 | 1.163602 | 1.034447 | 0.690929 |
| Distinct | 5 | 0.058646 | 0.091057 | 0.061067 | 0.039190 |
| Top-K | 9 | 0.316496 | 0.576662 | 0.811134 | 0.302501 |
| Joins | 24 | 0.825766 | 1.533574 | 0.988383 | 0.728629 |
| Sets | 2 | 0.050573 | 0.057435 | 0.048675 | 0.029247 |
| Windows | 1 | 0.011875 | 0.043781 | 0.013579 | 0.014507 |
| Wide scans | 4 | 0.300525 | 0.000721 | 0.000420 | 0.138735 |
| TPC-H | 22 | 1.558751 | 2.642843 | 2.052740 | 1.246947 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233963 | 0.675336 | 0.475799 | 0.366529 |
| Filters | 10 | 0.138251 | 0.282891 | 0.166686 | 0.088812 |
| Grouping | 25 | 0.802375 | 1.249412 | 1.105122 | 0.760678 |
| Distinct | 5 | 0.062112 | 0.098480 | 0.064200 | 0.042059 |
| Top-K | 9 | 0.324421 | 0.601726 | 0.817923 | 0.308473 |
| Joins | 24 | 0.844969 | 1.569290 | 1.005702 | 0.745291 |
| Sets | 2 | 0.052110 | 0.060417 | 0.050027 | 0.031080 |
| Windows | 1 | 0.012612 | 0.045243 | 0.014255 | 0.015145 |
| Wide scans | 4 | 0.354179 | 0.066865 | 0.051695 | 0.189802 |
| TPC-H | 22 | 1.638013 | 2.750500 | 2.132182 | 1.323020 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014547 | 0.014714 | 0.014707 | 0.014693 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156532 | 0.157015 | 0.156565 | 0.157174 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000896 | 0.000902 | 0.000890 | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171975 | 0.172631 | 0.172162 | 0.172761 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038496 | 0.040235 | 0.038388 | 0.037933 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.852762 | 6.576954 | 5.215206 | 3.285574 | — | — | — |
| Other work inside `collect()` | 0.081216 | 0.200850 | 0.071911 | 0.066285 | — | — | — |
| Public `collect()` | 3.933977 | 6.777804 | 5.287117 | 3.351859 | 2.318495 | — | — |
| Arrow export | 0.227674 | 0.225754 | 0.226797 | 0.234044 | 0.214507 | — | — |
| Execution through Arrow | 4.161651 | 7.003559 | 5.513913 | 3.585904 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.200148 | 7.043793 | 5.552301 | 3.623837 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.372123 | 7.216424 | 5.724463 | 3.796598 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014547 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156532 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171975 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038496 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.852762 | — | — | — |
| Other work inside `collect()` | 0.081216 | — | — | — |
| Public `collect()` | 3.933977 | 2.318495 | — | — |
| Arrow export | 0.227674 | 0.214507 | — | — |
| Execution through Arrow | 4.161651 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.200148 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.372123 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.856612 | 0.332927 | 0.523686 | 27.5% |
| Direct joins, outer joins and fanout | 22 | 0.738288 | 0.429731 | 0.308558 | 16.2% |
| Repeated inputs and subqueries | 9 | 0.455349 | 0.192092 | 0.263256 | 13.8% |
| Grouping and DISTINCT | 30 | 0.877493 | 0.638792 | 0.238701 | 12.5% |
| Lookups and filters | 19 | 0.372214 | 0.158682 | 0.213532 | 11.2% |
| Wide scans | 4 | 0.354179 | 0.204993 | 0.149186 | 7.8% |
| Decimal and conditional reductions | 2 | 0.156869 | 0.032820 | 0.124049 | 6.5% |
| Top-K | 9 | 0.324421 | 0.263112 | 0.061309 | 3.2% |
| Sets | 2 | 0.052110 | 0.036130 | 0.015980 | 0.8% |
| Windows | 1 | 0.012612 | 0.004359 | 0.008253 | 0.4% |
| **All common answers** | 109 | 4.200148 | 2.293637 | 1.906510 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.95% | 0.003897 | 1.384970 | 0.019213 | 0.001834 | 1.409914 |
| Joins | 24 | 21.43% | 0.003347 | 0.825766 | 0.014383 | 0.001473 | 0.844969 |
| Grouping | 24 | 18.05% | 0.007730 | 0.695366 | 0.014739 | 0.049781 | 0.767616 |
| Top-K | 9 | 8.21% | 0.001103 | 0.316496 | 0.006107 | 0.000715 | 0.324421 |
| Wide scans | 4 | 7.80% | 0.005090 | 0.300525 | 0.005484 | 0.043080 | 0.354179 |
| Filters | 10 | 3.39% | 0.001490 | 0.130744 | 0.005413 | 0.000605 | 0.138251 |
| Lookups | 9 | 2.02% | 0.014815 | 0.077802 | 0.011636 | 0.129710 | 0.233963 |
| Distinct | 5 | 1.52% | 0.000612 | 0.058646 | 0.002561 | 0.000294 | 0.062112 |
| Sets | 2 | 1.31% | 0.000270 | 0.050573 | 0.001139 | 0.000128 | 0.052110 |
| Windows | 1 | 0.31% | 0.000142 | 0.011875 | 0.000541 | 0.000055 | 0.012612 |
| **All common answers** | 109 | 100.00% | 0.038496 | 3.852762 | 0.081216 | 0.227674 | 4.200148 |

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
| Standard (80) | 2.459071 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.409914 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.331163 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.409914 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.844969 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.767616 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.354179 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.324421 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233963 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138251 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062112 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052110 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012612 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.409914 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.852231 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.609804 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.521084 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.331163 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263313 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.212638 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.451159 | 4.463006 | 0.011847 |
| Including session setup | 4.622379 | 4.634981 | 0.012602 |

**Drop** on the SQL-through-Arrow total.
