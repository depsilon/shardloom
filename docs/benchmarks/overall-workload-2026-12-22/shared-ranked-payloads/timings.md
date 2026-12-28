## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014680 | 0.014578 | 0.014609 | 0.014681 |
| Context creation | 0.155869 | 0.156904 | 0.156523 | 0.156503 |
| Registration | 0.000910 | 0.000899 | 0.000893 | 0.000903 |
| Session setup | 0.171459 | 0.172381 | 0.172025 | 0.172086 |
| SQL declaration | 0.043072 | 0.045283 | 0.042692 | 0.043204 |
| Engine execution | 5.407777 | 8.438055 | 7.592770 | 5.007457 |
| Other work inside `collect()` | 0.084446 | 0.207957 | 0.074216 | 0.069393 |
| Public `collect()` | 5.492222 | 8.646012 | 7.666986 | 5.076849 |
| Arrow export | 0.279509 | 0.271106 | 0.274246 | 0.282882 |
| Execution through Arrow | 5.771731 | 8.917118 | 7.941233 | 5.359731 |
| **SQL through Arrow** | 5.814803 | 8.962401 | 7.983925 | 5.402935 |
| **With session setup** | 5.986262 | 9.134782 | 8.155950 | 5.575022 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076865 | 0.489301 | 0.319274 | 0.215349 |
| Filters | 10 | 0.139673 | 0.276835 | 0.171879 | 0.090856 |
| Grouping | 25 | 0.762154 | 1.208881 | 1.159645 | 0.777216 |
| Distinct | 5 | 0.057282 | 0.088645 | 0.061222 | 0.038333 |
| Top-K | 9 | 0.327229 | 0.585346 | 0.948115 | 0.458184 |
| Joins | 24 | 1.259993 | 2.361594 | 1.498450 | 1.162553 |
| Sets | 2 | 0.050086 | 0.057607 | 0.047978 | 0.028816 |
| Windows | 1 | 0.011925 | 0.067101 | 0.013611 | 0.014831 |
| Wide scans | 4 | 0.511428 | 0.000727 | 0.686499 | 0.343165 |
| TPC-H | 22 | 2.211143 | 3.302018 | 2.686097 | 1.878153 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.236919 | 0.662469 | 0.474525 | 0.377435 |
| Filters | 10 | 0.147232 | 0.291925 | 0.178661 | 0.097384 |
| Grouping | 25 | 0.832251 | 1.295495 | 1.226363 | 0.842554 |
| Distinct | 5 | 0.060780 | 0.095967 | 0.064274 | 0.041347 |
| Top-K | 9 | 0.335287 | 0.610852 | 0.954683 | 0.464190 |
| Joins | 24 | 1.279085 | 2.397874 | 1.515653 | 1.179311 |
| Sets | 2 | 0.051624 | 0.060598 | 0.049337 | 0.030685 |
| Windows | 1 | 0.012651 | 0.068566 | 0.014272 | 0.015473 |
| Wide scans | 4 | 0.567738 | 0.067343 | 0.740024 | 0.399339 |
| TPC-H | 22 | 2.291237 | 3.411313 | 2.766132 | 1.955218 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014680 | 0.014578 | 0.014609 | 0.014681 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155869 | 0.156904 | 0.156523 | 0.156503 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000910 | 0.000899 | 0.000893 | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171459 | 0.172381 | 0.172025 | 0.172086 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038373 | 0.040458 | 0.037919 | 0.038106 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.025991 | 7.908252 | 7.127408 | 4.636561 | — | — | — |
| Other work inside `collect()` | 0.081362 | 0.202398 | 0.071325 | 0.066616 | — | — | — |
| Public `collect()` | 5.107353 | 8.110650 | 7.198733 | 4.703177 | 2.318495 | — | — |
| Arrow export | 0.231771 | 0.223857 | 0.225358 | 0.235108 | 0.214507 | — | — |
| Execution through Arrow | 5.339124 | 8.334507 | 7.424091 | 4.938285 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.377497 | 8.374965 | 7.462009 | 4.976392 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.548956 | 8.547346 | 7.634034 | 5.148478 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014680 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155869 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171459 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038373 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.025991 | — | — | — |
| Other work inside `collect()` | 0.081362 | — | — | — |
| Public `collect()` | 5.107353 | 2.318495 | — | — |
| Arrow export | 0.231771 | 0.214507 | — | — |
| Execution through Arrow | 5.339124 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.377497 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.548956 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.330106 | 0.332927 | 0.997179 | 32.3% |
| Direct joins, outer joins and fanout | 22 | 0.983897 | 0.429731 | 0.554166 | 18.0% |
| Repeated inputs and subqueries | 9 | 0.575903 | 0.192092 | 0.383811 | 12.4% |
| Wide scans | 4 | 0.567738 | 0.204993 | 0.362745 | 11.8% |
| Grouping and DISTINCT | 30 | 0.930607 | 0.638792 | 0.291815 | 9.5% |
| Lookups and filters | 19 | 0.384151 | 0.158682 | 0.225469 | 7.3% |
| Decimal and conditional reductions | 2 | 0.205535 | 0.032820 | 0.172715 | 5.6% |
| Top-K | 9 | 0.335287 | 0.263112 | 0.072175 | 2.3% |
| Sets | 2 | 0.051624 | 0.036130 | 0.015494 | 0.5% |
| Windows | 1 | 0.012651 | 0.004359 | 0.008291 | 0.3% |
| **All common answers** | 109 | 5.377497 | 2.293637 | 3.083860 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.06% | 0.004029 | 1.862768 | 0.019387 | 0.001866 | 1.888050 |
| Joins | 24 | 25.07% | 0.003317 | 1.259993 | 0.014256 | 0.001519 | 1.279085 |
| Grouping | 24 | 14.50% | 0.007712 | 0.728744 | 0.014688 | 0.046989 | 0.798132 |
| Wide scans | 4 | 10.18% | 0.005219 | 0.511428 | 0.005463 | 0.045629 | 0.567738 |
| Top-K | 9 | 6.51% | 0.001132 | 0.327229 | 0.006157 | 0.000768 | 0.335287 |
| Filters | 10 | 2.78% | 0.001490 | 0.139673 | 0.005439 | 0.000631 | 0.147232 |
| Lookups | 9 | 1.53% | 0.014412 | 0.076865 | 0.011746 | 0.133896 | 0.236919 |
| Distinct | 5 | 1.14% | 0.000632 | 0.057282 | 0.002568 | 0.000299 | 0.060780 |
| Sets | 2 | 1.00% | 0.000283 | 0.050086 | 0.001131 | 0.000125 | 0.051624 |
| Windows | 1 | 0.24% | 0.000147 | 0.011925 | 0.000528 | 0.000050 | 0.012651 |
| **All common answers** | 109 | 100.00% | 0.038373 | 5.025991 | 0.081362 | 0.231771 | 5.377497 |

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
| Standard (80) | 3.146849 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.888050 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.342599 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.888050 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.279085 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.798132 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.567738 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.335287 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.236919 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.147232 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060780 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051624 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012651 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.888050 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.027619 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.896245 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.742061 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.342599 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.264060 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.216864 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.837340 | 5.814803 | -0.022537 |
| Including session setup | 6.009534 | 5.986262 | -0.023271 |

**Retain** on the SQL-through-Arrow total.
