## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014630 | 0.014489 | 0.014661 | 0.014573 |
| Context creation | 0.157052 | 0.157112 | 0.156632 | 0.156876 |
| Registration | 0.000903 | 0.000912 | 0.000895 | 0.000896 |
| Session setup | 0.172585 | 0.172513 | 0.172188 | 0.172346 |
| SQL declaration | 0.043234 | 0.043909 | 0.042530 | 0.042597 |
| Engine execution | 5.751017 | 10.391274 | 8.111586 | 5.446593 |
| Other work inside `collect()` | 0.078670 | 0.194435 | 0.069021 | 0.064044 |
| Public `collect()` | 5.829687 | 10.585709 | 8.180607 | 5.510637 |
| Arrow export | 0.282808 | 0.272993 | 0.272304 | 0.284182 |
| Execution through Arrow | 6.112495 | 10.858702 | 8.452911 | 5.794819 |
| **SQL through Arrow** | 6.155729 | 10.902611 | 8.495441 | 5.837416 |
| **With session setup** | 6.328314 | 11.075125 | 8.667629 | 6.009761 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077992 | 0.445062 | 0.317598 | 0.209809 |
| Filters | 10 | 0.140827 | 0.243636 | 0.170529 | 0.085338 |
| Grouping | 25 | 0.882429 | 1.664551 | 1.298812 | 0.905450 |
| Distinct | 5 | 0.112734 | 0.123681 | 0.124321 | 0.097204 |
| Top-K | 9 | 0.338687 | 1.087125 | 1.060452 | 0.545861 |
| Joins | 24 | 1.249740 | 3.218968 | 1.523163 | 1.177904 |
| Sets | 2 | 0.050298 | 0.075390 | 0.049820 | 0.029533 |
| Windows | 1 | 0.011925 | 0.067385 | 0.013795 | 0.014013 |
| Wide scans | 4 | 0.605039 | 0.000757 | 0.777283 | 0.441526 |
| TPC-H | 22 | 2.281345 | 3.464719 | 2.775814 | 1.939956 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235801 | 0.614363 | 0.469936 | 0.368691 |
| Filters | 10 | 0.148332 | 0.258742 | 0.177445 | 0.091983 |
| Grouping | 25 | 0.953799 | 1.747323 | 1.363325 | 0.973209 |
| Distinct | 5 | 0.116238 | 0.130829 | 0.127441 | 0.100265 |
| Top-K | 9 | 0.346817 | 1.110816 | 1.067221 | 0.551827 |
| Joins | 24 | 1.268987 | 3.255257 | 1.540488 | 1.194830 |
| Sets | 2 | 0.051833 | 0.078240 | 0.051143 | 0.031436 |
| Windows | 1 | 0.012657 | 0.068821 | 0.014419 | 0.014655 |
| Wide scans | 4 | 0.659358 | 0.065275 | 0.830126 | 0.494488 |
| TPC-H | 22 | 2.361908 | 3.572945 | 2.853896 | 2.016031 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014630 | 0.014489 | 0.014661 | 0.014573 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157052 | 0.157112 | 0.156632 | 0.156876 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000903 | 0.000912 | 0.000895 | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172585 | 0.172513 | 0.172188 | 0.172346 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038236 | 0.039161 | 0.037777 | 0.037873 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.362426 | 9.888168 | 7.645215 | 5.063963 | — | — | — |
| Other work inside `collect()` | 0.076513 | 0.190109 | 0.067083 | 0.062213 | — | — | — |
| Public `collect()` | 5.438939 | 10.078277 | 7.712298 | 5.126176 | 2.318495 | — | — |
| Arrow export | 0.233591 | 0.224660 | 0.224346 | 0.236318 | 0.214507 | — | — |
| Execution through Arrow | 5.672530 | 10.302938 | 7.936644 | 5.362494 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.710766 | 10.342098 | 7.974421 | 5.400367 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.883351 | 10.514612 | 8.146609 | 5.572713 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014630 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157052 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172585 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038236 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.362426 | — | — | — |
| Other work inside `collect()` | 0.076513 | — | — | — |
| Public `collect()` | 5.438939 | 2.318495 | — | — |
| Arrow export | 0.233591 | 0.214507 | — | — |
| Execution through Arrow | 5.672530 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.710766 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.883351 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.336587 | 0.332927 | 1.003661 | 29.4% |
| Direct joins, outer joins and fanout | 22 | 0.972694 | 0.429731 | 0.542963 | 15.9% |
| Grouping and DISTINCT | 30 | 1.108083 | 0.638792 | 0.469291 | 13.7% |
| Wide scans | 4 | 0.659358 | 0.204993 | 0.454365 | 13.3% |
| Repeated inputs and subqueries | 9 | 0.626287 | 0.192092 | 0.434195 | 12.7% |
| Lookups and filters | 19 | 0.384133 | 0.158682 | 0.225451 | 6.6% |
| Decimal and conditional reductions | 2 | 0.212317 | 0.032820 | 0.179498 | 5.3% |
| Top-K | 9 | 0.346817 | 0.263112 | 0.083706 | 2.4% |
| Sets | 2 | 0.051833 | 0.036130 | 0.015702 | 0.5% |
| Windows | 1 | 0.012657 | 0.004359 | 0.008298 | 0.2% |
| **All common answers** | 109 | 5.710766 | 2.293637 | 3.417129 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.92% | 0.003953 | 1.926065 | 0.019195 | 0.001817 | 1.951031 |
| Joins | 24 | 23.31% | 0.003348 | 1.249740 | 0.014351 | 0.001548 | 1.268987 |
| Grouping | 24 | 15.83% | 0.007585 | 0.849119 | 0.013692 | 0.049317 | 0.919713 |
| Wide scans | 4 | 11.28% | 0.005255 | 0.605039 | 0.004578 | 0.044486 | 0.659358 |
| Top-K | 9 | 6.32% | 0.001136 | 0.338687 | 0.006206 | 0.000788 | 0.346817 |
| Filters | 10 | 2.63% | 0.001477 | 0.140827 | 0.005396 | 0.000632 | 0.148332 |
| Distinct | 5 | 2.10% | 0.000626 | 0.112734 | 0.002561 | 0.000316 | 0.116238 |
| Lookups | 9 | 1.45% | 0.014422 | 0.077992 | 0.008872 | 0.134515 | 0.235801 |
| Sets | 2 | 0.94% | 0.000286 | 0.050298 | 0.001131 | 0.000118 | 0.051833 |
| Windows | 1 | 0.22% | 0.000146 | 0.011925 | 0.000531 | 0.000054 | 0.012657 |
| **All common answers** | 109 | 100.00% | 0.038236 | 5.362426 | 0.076513 | 0.233591 | 5.710766 |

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
| Standard (80) | 3.376790 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.951031 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.382945 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.951031 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.268987 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.919713 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.659358 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.346817 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235801 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148332 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.116238 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051833 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012657 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.951031 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.017159 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.003861 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.834650 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.382945 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.282835 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.238285 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.093148 | 6.155729 | 0.062581 |
| Including session setup | 6.264962 | 6.328314 | 0.063352 |

**Drop** on the SQL-through-Arrow total.
