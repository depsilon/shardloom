## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014603 | 0.014702 | 0.014758 | 0.014501 |
| Context creation | 0.156206 | 0.157186 | 0.157562 | 0.156586 |
| Registration | 0.000889 | 0.000895 | 0.000915 | 0.000903 |
| Session setup | 0.171698 | 0.172783 | 0.173235 | 0.171991 |
| SQL declaration | 0.043384 | 0.044805 | 0.043604 | 0.042720 |
| Engine execution | 4.800388 | 8.183526 | 6.884027 | 4.348229 |
| Other work inside `collect()` | 0.084313 | 0.206650 | 0.075201 | 0.069363 |
| Public `collect()` | 4.884700 | 8.390176 | 6.959228 | 4.417593 |
| Arrow export | 0.278163 | 0.277888 | 0.278422 | 0.284223 |
| Execution through Arrow | 5.162863 | 8.668064 | 7.237650 | 4.701815 |
| **SQL through Arrow** | 5.206247 | 8.712869 | 7.281255 | 4.744535 |
| **With session setup** | 5.377945 | 8.885651 | 7.454490 | 4.916526 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077601 | 0.482041 | 0.317295 | 0.196378 |
| Filters | 10 | 0.130083 | 0.268611 | 0.159768 | 0.083541 |
| Grouping | 25 | 0.766694 | 1.199446 | 1.161752 | 0.775976 |
| Distinct | 5 | 0.059213 | 0.089969 | 0.061831 | 0.039274 |
| Top-K | 9 | 0.328661 | 0.585749 | 0.946990 | 0.439469 |
| Joins | 24 | 0.935406 | 2.118902 | 1.120482 | 0.828100 |
| Sets | 2 | 0.050962 | 0.057618 | 0.047995 | 0.029209 |
| Windows | 1 | 0.011936 | 0.042373 | 0.013718 | 0.014504 |
| Wide scans | 4 | 0.299617 | 0.000701 | 0.449707 | 0.132972 |
| TPC-H | 22 | 2.140215 | 3.338115 | 2.604491 | 1.808808 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.238449 | 0.657074 | 0.474780 | 0.358214 |
| Filters | 10 | 0.137681 | 0.283711 | 0.166624 | 0.090044 |
| Grouping | 25 | 0.837128 | 1.287262 | 1.229449 | 0.846391 |
| Distinct | 5 | 0.062746 | 0.097143 | 0.064870 | 0.042269 |
| Top-K | 9 | 0.336763 | 0.610573 | 0.953831 | 0.445487 |
| Joins | 24 | 0.954564 | 2.155250 | 1.137876 | 0.844522 |
| Sets | 2 | 0.052500 | 0.060602 | 0.049341 | 0.031079 |
| Windows | 1 | 0.012660 | 0.043821 | 0.014382 | 0.015144 |
| Wide scans | 4 | 0.353016 | 0.067816 | 0.502346 | 0.185250 |
| TPC-H | 22 | 2.220740 | 3.449617 | 2.687756 | 1.886136 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014603 | 0.014702 | 0.014758 | 0.014501 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156206 | 0.157186 | 0.157562 | 0.156586 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000889 | 0.000895 | 0.000915 | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171698 | 0.172783 | 0.173235 | 0.171991 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038612 | 0.039975 | 0.038629 | 0.037935 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.414467 | 7.651567 | 6.413950 | 3.975777 | — | — | — |
| Other work inside `collect()` | 0.081274 | 0.201244 | 0.072255 | 0.066539 | — | — | — |
| Public `collect()` | 4.495741 | 7.852811 | 6.486206 | 4.042316 | 2.318495 | — | — |
| Arrow export | 0.229695 | 0.228320 | 0.226823 | 0.236207 | 0.214507 | — | — |
| Execution through Arrow | 4.725436 | 8.081131 | 6.713029 | 4.278523 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.764047 | 8.121106 | 6.751658 | 4.316458 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.935746 | 8.293888 | 6.924893 | 4.488449 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014603 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156206 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000889 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171698 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038612 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.414467 | — | — | — |
| Other work inside `collect()` | 0.081274 | — | — | — |
| Public `collect()` | 4.495741 | 2.318495 | — | — |
| Arrow export | 0.229695 | 0.214507 | — | — |
| Execution through Arrow | 4.725436 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.764047 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.935746 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.212910 | 0.332927 | 0.879983 | 35.6% |
| Repeated inputs and subqueries | 9 | 0.529938 | 0.192092 | 0.337846 | 13.7% |
| Direct joins, outer joins and fanout | 22 | 0.760382 | 0.429731 | 0.330651 | 13.4% |
| Grouping and DISTINCT | 30 | 0.922959 | 0.638792 | 0.284167 | 11.5% |
| Lookups and filters | 19 | 0.376130 | 0.158682 | 0.217448 | 8.8% |
| Decimal and conditional reductions | 2 | 0.206791 | 0.032820 | 0.173971 | 7.0% |
| Wide scans | 4 | 0.353016 | 0.204993 | 0.148023 | 6.0% |
| Top-K | 9 | 0.336763 | 0.263112 | 0.073651 | 3.0% |
| Sets | 2 | 0.052500 | 0.036130 | 0.016370 | 0.7% |
| Windows | 1 | 0.012660 | 0.004359 | 0.008301 | 0.3% |
| **All common answers** | 109 | 4.764047 | 2.293637 | 2.470410 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.52% | 0.003910 | 1.788529 | 0.019183 | 0.001868 | 1.813491 |
| Joins | 24 | 21.19% | 0.003309 | 0.935406 | 0.014341 | 0.001508 | 0.954564 |
| Grouping | 24 | 16.59% | 0.007731 | 0.732459 | 0.014666 | 0.047321 | 0.802178 |
| Top-K | 9 | 7.45% | 0.001135 | 0.328661 | 0.006202 | 0.000765 | 0.336763 |
| Wide scans | 4 | 6.79% | 0.005065 | 0.299617 | 0.005459 | 0.042875 | 0.353016 |
| Filters | 10 | 2.95% | 0.001466 | 0.130083 | 0.005508 | 0.000624 | 0.137681 |
| Lookups | 9 | 1.76% | 0.014960 | 0.077601 | 0.011645 | 0.134244 | 0.238449 |
| Distinct | 5 | 1.34% | 0.000623 | 0.059213 | 0.002589 | 0.000322 | 0.062746 |
| Sets | 2 | 1.15% | 0.000273 | 0.050962 | 0.001151 | 0.000115 | 0.052500 |
| Windows | 1 | 0.27% | 0.000141 | 0.011936 | 0.000532 | 0.000051 | 0.012660 |
| **All common answers** | 109 | 100.00% | 0.038612 | 4.414467 | 0.081274 | 0.229695 | 4.764047 |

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
| Standard (80) | 2.620648 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.813491 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.329908 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.813491 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.954564 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.802178 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353016 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.336763 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.238449 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137681 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062746 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052500 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012660 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.813491 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.882704 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.726530 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.527294 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.329908 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.265136 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.218983 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.271353 | 5.206247 | -0.065106 |
| Including session setup | 5.444371 | 5.377945 | -0.066426 |

**Retain** on the SQL-through-Arrow total.
