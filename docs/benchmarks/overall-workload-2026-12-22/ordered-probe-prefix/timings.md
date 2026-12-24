## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014844 | 0.014599 | 0.014893 | 0.014700 |
| Context creation | 0.158686 | 0.156056 | 0.158342 | 0.158012 |
| Registration | 0.000905 | 0.000900 | 0.000915 | 0.000910 |
| Session setup | 0.174436 | 0.171555 | 0.174150 | 0.173622 |
| SQL declaration | 0.042694 | 0.043759 | 0.042580 | 0.042020 |
| Engine execution | 13.511979 | 20.019876 | 18.432022 | 12.406752 |
| Other work inside `collect()` | 0.078727 | 0.194177 | 0.069063 | 0.062092 |
| Public `collect()` | 13.590706 | 20.214053 | 18.501085 | 12.468844 |
| Arrow export | 0.279346 | 0.276474 | 0.297328 | 0.273981 |
| Execution through Arrow | 13.870052 | 20.490527 | 18.798412 | 12.742825 |
| **SQL through Arrow** | 13.912746 | 20.534287 | 18.840992 | 12.784845 |
| **With session setup** | 14.087182 | 20.705841 | 19.015142 | 12.958467 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097866 | 0.553304 | 0.661827 | 0.247675 |
| Filters | 10 | 0.134929 | 0.241411 | 0.187966 | 0.086401 |
| Grouping | 25 | 1.317722 | 2.146231 | 1.806610 | 1.314440 |
| Distinct | 5 | 0.549346 | 0.185861 | 0.691798 | 0.536456 |
| Top-K | 9 | 1.119753 | 1.406499 | 1.952298 | 0.843215 |
| Joins | 24 | 1.343818 | 3.372554 | 1.873611 | 1.266536 |
| Sets | 2 | 0.350523 | 0.157083 | 0.337771 | 0.281715 |
| Windows | 1 | 0.041025 | 0.098038 | 0.041455 | 0.044080 |
| Wide scans | 4 | 0.601647 | 0.001045 | 0.940473 | 0.425862 |
| TPC-H | 22 | 7.955349 | 11.857849 | 9.938212 | 7.360373 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.252071 | 0.718157 | 0.811310 | 0.396462 |
| Filters | 10 | 0.142433 | 0.256276 | 0.194666 | 0.092940 |
| Grouping | 25 | 1.386111 | 2.231576 | 1.872768 | 1.378782 |
| Distinct | 5 | 0.552941 | 0.193547 | 0.694928 | 0.539518 |
| Top-K | 9 | 1.127857 | 1.429887 | 1.959115 | 0.849181 |
| Joins | 24 | 1.363045 | 3.408273 | 1.890516 | 1.282704 |
| Sets | 2 | 0.352027 | 0.159909 | 0.339143 | 0.283026 |
| Windows | 1 | 0.041793 | 0.099422 | 0.042092 | 0.044729 |
| Wide scans | 4 | 0.656012 | 0.064706 | 0.994991 | 0.479143 |
| TPC-H | 22 | 8.038458 | 11.972534 | 10.041464 | 7.438359 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014844 | 0.014599 | 0.014893 | 0.014700 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158686 | 0.156056 | 0.158342 | 0.158012 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000905 | 0.000900 | 0.000915 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174436 | 0.171555 | 0.174150 | 0.173622 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037565 | 0.038897 | 0.037795 | 0.037108 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.894358 | 19.279187 | 17.518690 | 11.781186 | — | — | — |
| Other work inside `collect()` | 0.076548 | 0.189930 | 0.067077 | 0.060231 | — | — | — |
| Public `collect()` | 12.970906 | 19.469117 | 17.585767 | 11.841417 | 2.318495 | — | — |
| Arrow export | 0.227813 | 0.223437 | 0.225051 | 0.224173 | 0.214507 | — | — |
| Execution through Arrow | 13.198719 | 19.692554 | 17.810818 | 12.065590 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.236284 | 19.731452 | 17.848614 | 12.102697 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.410720 | 19.903006 | 18.022763 | 12.276319 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014844 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158686 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174436 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037565 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.894358 | — | — | — |
| Other work inside `collect()` | 0.076548 | — | — | — |
| Public `collect()` | 12.970906 | 2.318495 | — | — |
| Arrow export | 0.227813 | 0.214507 | — | — |
| Execution through Arrow | 13.198719 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.236284 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.410720 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 57.17% | 0.004115 | 7.371257 | 0.019125 | 0.001772 | 7.396269 |
| Joins | 24 | 10.42% | 0.003311 | 1.343818 | 0.014424 | 0.001491 | 1.363045 |
| Grouping | 24 | 9.96% | 0.007605 | 1.284194 | 0.013707 | 0.046332 | 1.351838 |
| Top-K | 9 | 8.68% | 0.001144 | 1.119753 | 0.006218 | 0.000742 | 1.127857 |
| Wide scans | 4 | 4.67% | 0.004853 | 0.601647 | 0.004456 | 0.045057 | 0.656012 |
| Distinct | 5 | 4.26% | 0.000619 | 0.549346 | 0.002619 | 0.000356 | 0.552941 |
| Sets | 2 | 2.72% | 0.000276 | 0.350523 | 0.001096 | 0.000133 | 0.352027 |
| Filters | 10 | 1.05% | 0.001442 | 0.134929 | 0.005441 | 0.000620 | 0.142433 |
| Lookups | 9 | 0.76% | 0.014053 | 0.097866 | 0.008904 | 0.131247 | 0.252071 |
| Windows | 1 | 0.32% | 0.000148 | 0.041025 | 0.000559 | 0.000061 | 0.041793 |
| **All common answers** | 109 | 100.00% | 0.037565 | 12.894358 | 0.076548 | 0.227813 | 13.236284 |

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
| TPC-H (21) | 7.396269 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.192617 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.647398 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.396269 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.363045 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.351838 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.127857 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.656012 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.552941 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.352027 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.252071 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.142433 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041793 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.396269 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.690314 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.518211 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.103692 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.647398 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.444075 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.436325 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 13.865002 | 13.912746 | 0.047744 |
| Including session setup | 14.037781 | 14.087182 | 0.049401 |

**Drop** on the SQL-through-Arrow total.
