## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014720 | 0.014945 | 0.014611 | 0.014966 |
| Context creation | 0.158754 | 0.156557 | 0.156177 | 0.160549 |
| Registration | 0.000915 | 0.000894 | 0.000893 | 0.000918 |
| Session setup | 0.174390 | 0.172396 | 0.171681 | 0.176434 |
| SQL declaration | 0.043718 | 0.044735 | 0.043531 | 0.043653 |
| Engine execution | 5.354392 | 8.541758 | 7.545575 | 4.963901 |
| Other work inside `collect()` | 0.085302 | 0.207652 | 0.074619 | 0.069397 |
| Public `collect()` | 5.439694 | 8.749409 | 7.620194 | 5.033298 |
| Arrow export | 0.280512 | 0.275781 | 0.276860 | 0.289576 |
| Execution through Arrow | 5.720206 | 9.025190 | 7.897055 | 5.322874 |
| **SQL through Arrow** | 5.763924 | 9.069925 | 7.940586 | 5.366527 |
| **With session setup** | 5.938314 | 9.242321 | 8.112266 | 5.542962 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077525 | 0.471560 | 0.319650 | 0.213662 |
| Filters | 10 | 0.140570 | 0.276706 | 0.172212 | 0.091952 |
| Grouping | 25 | 0.759951 | 1.195582 | 1.162523 | 0.774797 |
| Distinct | 5 | 0.057370 | 0.088491 | 0.060919 | 0.037675 |
| Top-K | 9 | 0.329832 | 0.586969 | 0.958278 | 0.450798 |
| Joins | 24 | 1.262993 | 2.399085 | 1.519759 | 1.183106 |
| Sets | 2 | 0.050891 | 0.056813 | 0.048621 | 0.029498 |
| Windows | 1 | 0.012148 | 0.043105 | 0.013622 | 0.014844 |
| Wide scans | 4 | 0.519984 | 0.000739 | 0.691711 | 0.338407 |
| TPC-H | 22 | 2.143126 | 3.422709 | 2.598278 | 1.829162 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.238784 | 0.645647 | 0.475272 | 0.375751 |
| Filters | 10 | 0.148212 | 0.291685 | 0.178878 | 0.098451 |
| Grouping | 25 | 0.830692 | 1.283664 | 1.230275 | 0.845092 |
| Distinct | 5 | 0.060882 | 0.095731 | 0.063975 | 0.040661 |
| Top-K | 9 | 0.337937 | 0.612176 | 0.964945 | 0.456742 |
| Joins | 24 | 1.282166 | 2.435049 | 1.537063 | 1.199591 |
| Sets | 2 | 0.052440 | 0.059845 | 0.049948 | 0.031353 |
| Windows | 1 | 0.012881 | 0.044615 | 0.014301 | 0.015531 |
| Wide scans | 4 | 0.576227 | 0.067134 | 0.746941 | 0.396619 |
| TPC-H | 22 | 2.223702 | 3.534379 | 2.678987 | 1.906736 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014720 | 0.014945 | 0.014611 | 0.014966 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158754 | 0.156557 | 0.156177 | 0.160549 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000915 | 0.000894 | 0.000893 | 0.000918 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174390 | 0.172396 | 0.171681 | 0.176434 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038801 | 0.039910 | 0.038451 | 0.038598 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.975034 | 8.006602 | 7.083797 | 4.594381 | — | — | — |
| Other work inside `collect()` | 0.082162 | 0.202196 | 0.071716 | 0.066426 | — | — | — |
| Public `collect()` | 5.057196 | 8.208798 | 7.155512 | 4.660808 | 2.318495 | — | — |
| Arrow export | 0.232528 | 0.226845 | 0.227728 | 0.241520 | 0.214507 | — | — |
| Execution through Arrow | 5.289724 | 8.435643 | 7.383240 | 4.902328 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.328525 | 8.475552 | 7.421692 | 4.940925 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.502914 | 8.647948 | 7.593373 | 5.117360 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014720 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158754 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000915 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174390 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038801 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.975034 | — | — | — |
| Other work inside `collect()` | 0.082162 | — | — | — |
| Public `collect()` | 5.057196 | 2.318495 | — | — |
| Arrow export | 0.232528 | 0.214507 | — | — |
| Execution through Arrow | 5.289724 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.328525 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.502914 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.317951 | 0.332927 | 0.985024 | 32.5% |
| Direct joins, outer joins and fanout | 22 | 0.979646 | 0.429731 | 0.549915 | 18.1% |
| Wide scans | 4 | 0.576227 | 0.204993 | 0.371234 | 12.2% |
| Repeated inputs and subqueries | 9 | 0.540462 | 0.192092 | 0.348370 | 11.5% |
| Grouping and DISTINCT | 30 | 0.916889 | 0.638792 | 0.278097 | 9.2% |
| Lookups and filters | 19 | 0.386997 | 0.158682 | 0.228315 | 7.5% |
| Decimal and conditional reductions | 2 | 0.207095 | 0.032820 | 0.174276 | 5.7% |
| Top-K | 9 | 0.337937 | 0.263112 | 0.074826 | 2.5% |
| Sets | 2 | 0.052440 | 0.036130 | 0.016310 | 0.5% |
| Windows | 1 | 0.012881 | 0.004359 | 0.008522 | 0.3% |
| **All common answers** | 109 | 5.328525 | 2.293637 | 3.034888 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.13% | 0.003990 | 1.797535 | 0.019366 | 0.001890 | 1.822781 |
| Joins | 24 | 25.39% | 0.003340 | 1.262993 | 0.014294 | 0.001538 | 1.282166 |
| Grouping | 24 | 14.60% | 0.007918 | 0.726185 | 0.014678 | 0.047433 | 0.796214 |
| Wide scans | 4 | 10.45% | 0.005051 | 0.519984 | 0.005567 | 0.045626 | 0.576227 |
| Top-K | 9 | 6.63% | 0.001139 | 0.329832 | 0.006223 | 0.000744 | 0.337937 |
| Filters | 10 | 2.83% | 0.001511 | 0.140570 | 0.005511 | 0.000620 | 0.148212 |
| Lookups | 9 | 1.56% | 0.014798 | 0.077525 | 0.012275 | 0.134185 | 0.238784 |
| Distinct | 5 | 1.15% | 0.000629 | 0.057370 | 0.002571 | 0.000311 | 0.060882 |
| Sets | 2 | 1.02% | 0.000283 | 0.050891 | 0.001139 | 0.000127 | 0.052440 |
| Windows | 1 | 0.24% | 0.000141 | 0.012148 | 0.000536 | 0.000055 | 0.012881 |
| **All common answers** | 109 | 100.00% | 0.038801 | 4.975034 | 0.082162 | 0.232528 | 5.328525 |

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
| Standard (80) | 3.162073 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.822781 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.343670 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.822781 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.282166 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.796214 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.576227 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.337937 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.238784 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148212 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060882 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052440 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012881 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.822781 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.029806 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.897689 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.752997 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.343670 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.264155 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217426 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.668800 | 5.763924 | 0.095124 |
| Including session setup | 5.839272 | 5.938314 | 0.099042 |

**Drop** on the SQL-through-Arrow total.
