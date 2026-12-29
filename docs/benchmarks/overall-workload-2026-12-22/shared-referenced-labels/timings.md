## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014789 | 0.014632 | 0.014687 | 0.014955 |
| Context creation | 0.158635 | 0.156690 | 0.156289 | 0.158178 |
| Registration | 0.000906 | 0.000903 | 0.000891 | 0.000904 |
| Session setup | 0.174329 | 0.172226 | 0.171868 | 0.174037 |
| SQL declaration | 0.043260 | 0.044548 | 0.043084 | 0.042944 |
| Engine execution | 4.744859 | 8.127037 | 6.779138 | 4.291591 |
| Other work inside `collect()` | 0.084082 | 0.205205 | 0.074861 | 0.069032 |
| Public `collect()` | 4.828940 | 8.332242 | 6.853999 | 4.360623 |
| Arrow export | 0.275953 | 0.270838 | 0.270801 | 0.277079 |
| Execution through Arrow | 5.104893 | 8.603081 | 7.124800 | 4.637701 |
| **SQL through Arrow** | 5.148153 | 8.647628 | 7.167885 | 4.680645 |
| **With session setup** | 5.322482 | 8.819854 | 7.339753 | 4.854682 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076626 | 0.476277 | 0.316630 | 0.208033 |
| Filters | 10 | 0.130203 | 0.267256 | 0.160175 | 0.082746 |
| Grouping | 25 | 0.732284 | 1.175112 | 1.048214 | 0.689607 |
| Distinct | 5 | 0.057938 | 0.088187 | 0.061329 | 0.038954 |
| Top-K | 9 | 0.327311 | 0.586927 | 0.952976 | 0.452816 |
| Joins | 24 | 0.929213 | 2.111450 | 1.116683 | 0.828541 |
| Sets | 2 | 0.050609 | 0.058757 | 0.048305 | 0.029262 |
| Windows | 1 | 0.012250 | 0.043053 | 0.013597 | 0.014580 |
| Wide scans | 4 | 0.294535 | 0.000715 | 0.452421 | 0.141876 |
| TPC-H | 22 | 2.133889 | 3.319303 | 2.608809 | 1.805176 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.236111 | 0.646159 | 0.468686 | 0.365807 |
| Filters | 10 | 0.137870 | 0.281996 | 0.167014 | 0.089273 |
| Grouping | 25 | 0.802235 | 1.262778 | 1.115330 | 0.756755 |
| Distinct | 5 | 0.061358 | 0.095371 | 0.064470 | 0.041878 |
| Top-K | 9 | 0.335411 | 0.611724 | 0.959702 | 0.458789 |
| Joins | 24 | 0.948253 | 2.147324 | 1.134141 | 0.845174 |
| Sets | 2 | 0.052107 | 0.061710 | 0.049699 | 0.031152 |
| Windows | 1 | 0.012953 | 0.044478 | 0.014255 | 0.015219 |
| Wide scans | 4 | 0.347798 | 0.066814 | 0.504549 | 0.193657 |
| TPC-H | 22 | 2.214055 | 3.429275 | 2.690039 | 1.882939 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014789 | 0.014632 | 0.014687 | 0.014955 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158635 | 0.156690 | 0.156289 | 0.158178 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000906 | 0.000903 | 0.000891 | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174329 | 0.172226 | 0.171868 | 0.174037 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038170 | 0.039791 | 0.038247 | 0.037936 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.361034 | 7.597567 | 6.314494 | 3.921201 | — | — | — |
| Other work inside `collect()` | 0.080888 | 0.199828 | 0.071929 | 0.066162 | — | — | — |
| Public `collect()` | 4.441922 | 7.797395 | 6.386423 | 3.987362 | 2.318495 | — | — |
| Arrow export | 0.228288 | 0.222551 | 0.220804 | 0.228508 | 0.214507 | — | — |
| Execution through Arrow | 4.670210 | 8.019946 | 6.607227 | 4.215870 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.708381 | 8.059738 | 6.645473 | 4.253805 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.882710 | 8.231964 | 6.817341 | 4.427842 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014789 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158635 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174329 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038170 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.361034 | — | — | — |
| Other work inside `collect()` | 0.080888 | — | — | — |
| Public `collect()` | 4.441922 | 2.318495 | — | — |
| Arrow export | 0.228288 | 0.214507 | — | — |
| Execution through Arrow | 4.670210 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.708381 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.882710 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.208878 | 0.332927 | 0.875951 | 36.3% |
| Repeated inputs and subqueries | 9 | 0.530125 | 0.192092 | 0.338033 | 14.0% |
| Direct joins, outer joins and fanout | 22 | 0.752307 | 0.429731 | 0.322576 | 13.4% |
| Grouping and DISTINCT | 30 | 0.886816 | 0.638792 | 0.248024 | 10.3% |
| Lookups and filters | 19 | 0.373981 | 0.158682 | 0.215299 | 8.9% |
| Decimal and conditional reductions | 2 | 0.208004 | 0.032820 | 0.175184 | 7.3% |
| Wide scans | 4 | 0.347798 | 0.204993 | 0.142805 | 5.9% |
| Top-K | 9 | 0.335411 | 0.263112 | 0.072300 | 3.0% |
| Sets | 2 | 0.052107 | 0.036130 | 0.015976 | 0.7% |
| Windows | 1 | 0.012953 | 0.004359 | 0.008594 | 0.4% |
| **All common answers** | 109 | 4.708381 | 2.293637 | 2.414744 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.90% | 0.003919 | 1.783840 | 0.019133 | 0.001897 | 1.808790 |
| Joins | 24 | 21.31% | 0.003311 | 0.929213 | 0.014232 | 0.001496 | 0.948253 |
| Grouping | 24 | 16.02% | 0.007744 | 0.698509 | 0.014549 | 0.046928 | 0.767729 |
| Top-K | 9 | 7.51% | 0.001143 | 0.327311 | 0.006199 | 0.000758 | 0.335411 |
| Wide scans | 4 | 6.75% | 0.005173 | 0.294535 | 0.005460 | 0.042631 | 0.347798 |
| Filters | 10 | 2.99% | 0.001517 | 0.130203 | 0.005532 | 0.000618 | 0.137870 |
| Lookups | 9 | 1.76% | 0.014377 | 0.076626 | 0.011621 | 0.133487 | 0.236111 |
| Distinct | 5 | 1.33% | 0.000593 | 0.057938 | 0.002522 | 0.000305 | 0.061358 |
| Sets | 2 | 1.16% | 0.000257 | 0.050609 | 0.001123 | 0.000118 | 0.052107 |
| Windows | 1 | 0.28% | 0.000137 | 0.012250 | 0.000516 | 0.000050 | 0.012953 |
| **All common answers** | 109 | 100.00% | 0.038170 | 4.361034 | 0.080888 | 0.228288 | 4.708381 |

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
| Standard (80) | 2.576727 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.808790 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.322864 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.808790 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.948253 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.767729 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.347798 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.335411 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.236111 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137870 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061358 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052107 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012953 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.808790 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.853236 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.721494 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.522014 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.322864 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262042 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217941 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.153296 | 5.148153 | -0.005144 |
| Including session setup | 5.327638 | 5.322482 | -0.005157 |

**Retain** on the SQL-through-Arrow total.
