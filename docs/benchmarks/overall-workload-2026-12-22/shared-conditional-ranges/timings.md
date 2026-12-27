## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014675 | 0.014541 | 0.014460 | 0.014682 |
| Context creation | 0.157137 | 0.155500 | 0.156945 | 0.157515 |
| Registration | 0.000895 | 0.000891 | 0.000908 | 0.000901 |
| Session setup | 0.172707 | 0.170932 | 0.172314 | 0.173098 |
| SQL declaration | 0.042273 | 0.044122 | 0.042432 | 0.042253 |
| Engine execution | 5.957628 | 10.743395 | 8.746039 | 5.733978 |
| Other work inside `collect()` | 0.077937 | 0.195261 | 0.068512 | 0.062975 |
| Public `collect()` | 6.035564 | 10.938656 | 8.814551 | 5.796953 |
| Arrow export | 0.280720 | 0.273126 | 0.276498 | 0.280885 |
| Execution through Arrow | 6.316284 | 11.211782 | 9.091049 | 6.077838 |
| **SQL through Arrow** | 6.358557 | 11.255905 | 9.133481 | 6.120092 |
| **With session setup** | 6.531264 | 11.426837 | 9.305794 | 6.293189 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077913 | 0.449462 | 0.319742 | 0.217582 |
| Filters | 10 | 0.134448 | 0.239631 | 0.182293 | 0.087669 |
| Grouping | 25 | 0.915879 | 1.685203 | 1.468863 | 0.931164 |
| Distinct | 5 | 0.168118 | 0.182178 | 0.204855 | 0.153507 |
| Top-K | 9 | 0.353691 | 1.223525 | 1.140247 | 0.640084 |
| Joins | 24 | 1.328051 | 3.331067 | 1.807122 | 1.248297 |
| Sets | 2 | 0.049746 | 0.074387 | 0.051491 | 0.029659 |
| Windows | 1 | 0.011871 | 0.067421 | 0.013532 | 0.014516 |
| Wide scans | 4 | 0.595845 | 0.000740 | 0.774805 | 0.445722 |
| TPC-H | 22 | 2.322067 | 3.489781 | 2.783087 | 1.965777 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237526 | 0.618979 | 0.471743 | 0.375675 |
| Filters | 10 | 0.141868 | 0.254681 | 0.189097 | 0.094203 |
| Grouping | 25 | 0.982994 | 1.768701 | 1.536115 | 0.995489 |
| Distinct | 5 | 0.171486 | 0.189359 | 0.207968 | 0.156476 |
| Top-K | 9 | 0.361799 | 1.247385 | 1.146921 | 0.646010 |
| Joins | 24 | 1.347269 | 3.367216 | 1.824341 | 1.264892 |
| Sets | 2 | 0.051267 | 0.077251 | 0.052818 | 0.031536 |
| Windows | 1 | 0.012587 | 0.068837 | 0.014203 | 0.015151 |
| Wide scans | 4 | 0.651015 | 0.065445 | 0.828363 | 0.499166 |
| TPC-H | 22 | 2.400747 | 3.598052 | 2.861913 | 2.041494 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014675 | 0.014541 | 0.014460 | 0.014682 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157137 | 0.155500 | 0.156945 | 0.157515 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000895 | 0.000891 | 0.000908 | 0.000901 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172707 | 0.170932 | 0.172314 | 0.173098 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037620 | 0.039358 | 0.037718 | 0.037595 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.552647 | 10.214167 | 8.263538 | 5.329441 | — | — | — |
| Other work inside `collect()` | 0.075833 | 0.190883 | 0.066606 | 0.061201 | — | — | — |
| Public `collect()` | 5.628480 | 10.405050 | 8.330144 | 5.390643 | 2.318495 | — | — |
| Arrow export | 0.232929 | 0.225314 | 0.227609 | 0.232893 | 0.214507 | — | — |
| Execution through Arrow | 5.861409 | 10.630364 | 8.557753 | 5.623536 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.899029 | 10.669722 | 8.595471 | 5.661130 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.071735 | 10.840654 | 8.767784 | 5.834228 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014675 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157137 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172707 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037620 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.552647 | — | — | — |
| Other work inside `collect()` | 0.075833 | — | — | — |
| Public `collect()` | 5.628480 | 2.318495 | — | — |
| Arrow export | 0.232929 | 0.214507 | — | — |
| Execution through Arrow | 5.861409 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.899029 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.071735 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.394895 | 0.332927 | 1.061969 | 29.5% |
| Direct joins, outer joins and fanout | 22 | 1.006230 | 0.429731 | 0.576499 | 16.0% |
| Grouping and DISTINCT | 30 | 1.196636 | 0.638792 | 0.557844 | 15.5% |
| Wide scans | 4 | 0.651015 | 0.204993 | 0.446022 | 12.4% |
| Repeated inputs and subqueries | 9 | 0.635336 | 0.192092 | 0.443244 | 12.3% |
| Lookups and filters | 19 | 0.379394 | 0.158682 | 0.220712 | 6.1% |
| Decimal and conditional reductions | 2 | 0.209870 | 0.032820 | 0.177051 | 4.9% |
| Top-K | 9 | 0.361799 | 0.263112 | 0.098687 | 2.7% |
| Sets | 2 | 0.051267 | 0.036130 | 0.015136 | 0.4% |
| Windows | 1 | 0.012587 | 0.004359 | 0.008228 | 0.2% |
| **All common answers** | 109 | 5.899029 | 2.293637 | 3.605392 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.12% | 0.003942 | 1.950315 | 0.019125 | 0.001811 | 1.975193 |
| Joins | 24 | 23.92% | 0.003381 | 1.328051 | 0.014310 | 0.001528 | 1.347269 |
| Grouping | 24 | 15.90% | 0.007525 | 0.882651 | 0.013526 | 0.045317 | 0.949020 |
| Wide scans | 4 | 10.73% | 0.004931 | 0.595845 | 0.004474 | 0.045764 | 0.651015 |
| Top-K | 9 | 6.37% | 0.001147 | 0.353691 | 0.006196 | 0.000765 | 0.361799 |
| Distinct | 5 | 3.03% | 0.000594 | 0.168118 | 0.002479 | 0.000296 | 0.171486 |
| Filters | 10 | 2.42% | 0.001460 | 0.134448 | 0.005347 | 0.000612 | 0.141868 |
| Lookups | 9 | 1.40% | 0.014213 | 0.077913 | 0.008739 | 0.136662 | 0.237526 |
| Sets | 2 | 0.90% | 0.000287 | 0.049746 | 0.001116 | 0.000117 | 0.051267 |
| Windows | 1 | 0.21% | 0.000140 | 0.011871 | 0.000521 | 0.000056 | 0.012587 |
| **All common answers** | 109 | 100.00% | 0.037620 | 5.552647 | 0.075833 | 0.232929 | 5.899029 |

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
| Standard (80) | 3.534185 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.975193 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.389651 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.975193 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.347269 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.949020 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.651015 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.361799 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237526 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.171486 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.141868 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.051267 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012587 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.975193 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.094740 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.071549 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.827095 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.389651 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.296051 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.244750 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.322227 | 6.358557 | 0.036330 |
| Including session setup | 6.494448 | 6.531264 | 0.036816 |

**Drop** on the SQL-through-Arrow total.
