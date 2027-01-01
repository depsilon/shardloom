## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014991 | 0.014716 | 0.014519 | 0.014579 |
| Context creation | 0.161731 | 0.156514 | 0.156883 | 0.157074 |
| Registration | 0.000892 | 0.000895 | 0.000898 | 0.000893 |
| Session setup | 0.177614 | 0.172125 | 0.172300 | 0.172546 |
| SQL declaration | 0.043645 | 0.044938 | 0.043303 | 0.043720 |
| Engine execution | 3.994222 | 6.914540 | 5.376666 | 3.423131 |
| Other work inside `collect()` | 0.085708 | 0.207163 | 0.076167 | 0.070944 |
| Public `collect()` | 4.079930 | 7.121703 | 5.452833 | 3.494075 |
| Arrow export | 0.274623 | 0.269427 | 0.281619 | 0.298805 |
| Execution through Arrow | 4.354553 | 7.391130 | 5.734452 | 3.792880 |
| **SQL through Arrow** | 4.398198 | 7.436068 | 5.777755 | 3.836600 |
| **With session setup** | 4.575812 | 7.608193 | 5.950055 | 4.009146 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078737 | 0.480384 | 0.319877 | 0.197475 |
| Filters | 10 | 0.131364 | 0.264949 | 0.159243 | 0.081297 |
| Grouping | 25 | 0.729826 | 1.168056 | 1.025946 | 0.684693 |
| Distinct | 5 | 0.058973 | 0.088564 | 0.061589 | 0.038938 |
| Top-K | 9 | 0.317994 | 0.572657 | 0.802873 | 0.300766 |
| Joins | 24 | 0.789075 | 1.518187 | 0.947522 | 0.723099 |
| Sets | 2 | 0.049664 | 0.057313 | 0.048390 | 0.028552 |
| Windows | 1 | 0.011916 | 0.042623 | 0.013535 | 0.013955 |
| Wide scans | 4 | 0.302602 | 0.000698 | 0.000425 | 0.136521 |
| TPC-H | 22 | 1.524071 | 2.721110 | 1.997267 | 1.217836 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237769 | 0.650963 | 0.485629 | 0.373888 |
| Filters | 10 | 0.139053 | 0.280052 | 0.166181 | 0.087930 |
| Grouping | 25 | 0.800300 | 1.255938 | 1.093364 | 0.753522 |
| Distinct | 5 | 0.062514 | 0.095852 | 0.064742 | 0.041946 |
| Top-K | 9 | 0.326123 | 0.597569 | 0.809835 | 0.306932 |
| Joins | 24 | 0.808548 | 1.554705 | 0.965345 | 0.739955 |
| Sets | 2 | 0.051198 | 0.060458 | 0.049758 | 0.030463 |
| Windows | 1 | 0.012650 | 0.044154 | 0.014222 | 0.014649 |
| Wide scans | 4 | 0.356122 | 0.067001 | 0.052434 | 0.191346 |
| TPC-H | 22 | 1.603921 | 2.829375 | 2.076245 | 1.295968 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014991 | 0.014716 | 0.014519 | 0.014579 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161731 | 0.156514 | 0.156883 | 0.157074 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000892 | 0.000895 | 0.000898 | 0.000893 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177614 | 0.172125 | 0.172300 | 0.172546 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038878 | 0.040057 | 0.038569 | 0.038848 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.788078 | 6.612881 | 5.104847 | 3.229879 | — | — | — |
| Other work inside `collect()` | 0.082577 | 0.201751 | 0.073072 | 0.068092 | — | — | — |
| Public `collect()` | 3.870654 | 6.814632 | 5.177918 | 3.297971 | 2.318495 | — | — |
| Arrow export | 0.227430 | 0.223404 | 0.234010 | 0.250904 | 0.214507 | — | — |
| Execution through Arrow | 4.098084 | 7.038036 | 5.411928 | 3.548875 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.136962 | 7.078093 | 5.450497 | 3.587722 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.314576 | 7.250218 | 5.622797 | 3.760268 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014991 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161731 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000892 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177614 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038878 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.788078 | — | — | — |
| Other work inside `collect()` | 0.082577 | — | — | — |
| Public `collect()` | 3.870654 | 2.318495 | — | — |
| Arrow export | 0.227430 | 0.214507 | — | — |
| Execution through Arrow | 4.098084 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.136962 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.314576 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.824873 | 0.332927 | 0.491947 | 26.7% |
| Direct joins, outer joins and fanout | 22 | 0.737426 | 0.429731 | 0.307695 | 16.7% |
| Repeated inputs and subqueries | 9 | 0.451598 | 0.192092 | 0.259506 | 14.1% |
| Grouping and DISTINCT | 30 | 0.875682 | 0.638792 | 0.236890 | 12.9% |
| Lookups and filters | 19 | 0.376822 | 0.158682 | 0.218140 | 11.8% |
| Wide scans | 4 | 0.356122 | 0.204993 | 0.151129 | 8.2% |
| Decimal and conditional reductions | 2 | 0.124468 | 0.032820 | 0.091648 | 5.0% |
| Top-K | 9 | 0.326123 | 0.263112 | 0.063012 | 3.4% |
| Sets | 2 | 0.051198 | 0.036130 | 0.015068 | 0.8% |
| Windows | 1 | 0.012650 | 0.004359 | 0.008291 | 0.4% |
| **All common answers** | 109 | 4.136962 | 2.293637 | 1.843325 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.70% | 0.004028 | 1.352236 | 0.019626 | 0.001853 | 1.377743 |
| Joins | 24 | 20.83% | 0.003317 | 0.789075 | 0.014592 | 0.001563 | 0.808548 |
| Grouping | 24 | 18.36% | 0.007734 | 0.695516 | 0.014889 | 0.047102 | 0.765242 |
| Top-K | 9 | 8.39% | 0.001135 | 0.317994 | 0.006260 | 0.000733 | 0.326123 |
| Wide scans | 4 | 7.99% | 0.005207 | 0.302602 | 0.005484 | 0.042829 | 0.356122 |
| Filters | 10 | 3.47% | 0.001480 | 0.131364 | 0.005591 | 0.000617 | 0.139053 |
| Lookups | 9 | 2.08% | 0.014941 | 0.078737 | 0.011849 | 0.132242 | 0.237769 |
| Distinct | 5 | 1.56% | 0.000621 | 0.058973 | 0.002606 | 0.000313 | 0.062514 |
| Sets | 2 | 1.31% | 0.000280 | 0.049664 | 0.001133 | 0.000120 | 0.051198 |
| Windows | 1 | 0.31% | 0.000135 | 0.011916 | 0.000546 | 0.000055 | 0.012650 |
| **All common answers** | 109 | 100.00% | 0.038878 | 3.788078 | 0.082577 | 0.227430 | 4.136962 |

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
| Standard (80) | 2.434567 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.377743 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.324652 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.377743 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.808548 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.765242 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.356122 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.326123 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237769 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139053 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062514 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051198 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012650 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.377743 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.855798 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.578797 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.524525 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.324652 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262933 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.212515 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.398198 | 0.056535 |
| Including session setup | 4.511398 | 4.575812 | 0.064414 |

**Drop** on the SQL-through-Arrow total.
