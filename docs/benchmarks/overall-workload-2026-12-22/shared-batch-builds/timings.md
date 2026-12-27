## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014913 | 0.014616 | 0.014533 | 0.014623 |
| Context creation | 0.158672 | 0.156988 | 0.156987 | 0.157210 |
| Registration | 0.000904 | 0.000894 | 0.000890 | 0.000892 |
| Session setup | 0.174488 | 0.172498 | 0.172410 | 0.172724 |
| SQL declaration | 0.042879 | 0.043889 | 0.042539 | 0.042547 |
| Engine execution | 6.026619 | 10.806425 | 8.903492 | 5.842135 |
| Other work inside `collect()` | 0.078081 | 0.192496 | 0.068467 | 0.062828 |
| Public `collect()` | 6.104700 | 10.998921 | 8.971958 | 5.904963 |
| Arrow export | 0.282074 | 0.274543 | 0.278970 | 0.279810 |
| Execution through Arrow | 6.386774 | 11.273463 | 9.250928 | 6.184773 |
| **SQL through Arrow** | 6.429653 | 11.317352 | 9.293467 | 6.227319 |
| **With session setup** | 6.604141 | 11.489849 | 9.465877 | 6.400044 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079280 | 0.445959 | 0.320047 | 0.212090 |
| Filters | 10 | 0.135117 | 0.242077 | 0.182240 | 0.089442 |
| Grouping | 25 | 0.915635 | 1.686761 | 1.498452 | 0.943357 |
| Distinct | 5 | 0.169077 | 0.181899 | 0.205421 | 0.154409 |
| Top-K | 9 | 0.354876 | 1.208996 | 1.128826 | 0.639585 |
| Joins | 24 | 1.320419 | 3.235607 | 1.818590 | 1.265899 |
| Sets | 2 | 0.051354 | 0.075309 | 0.054786 | 0.030632 |
| Windows | 1 | 0.012018 | 0.067815 | 0.013543 | 0.015051 |
| Wide scans | 4 | 0.606120 | 0.000732 | 0.774444 | 0.441915 |
| TPC-H | 22 | 2.382723 | 3.661270 | 2.907143 | 2.049755 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.239500 | 0.615459 | 0.471720 | 0.367882 |
| Filters | 10 | 0.142734 | 0.256957 | 0.189036 | 0.095991 |
| Grouping | 25 | 0.982486 | 1.769078 | 1.563023 | 1.009116 |
| Distinct | 5 | 0.172522 | 0.188984 | 0.208494 | 0.157368 |
| Top-K | 9 | 0.362915 | 1.232661 | 1.135566 | 0.645609 |
| Joins | 24 | 1.339642 | 3.271257 | 1.835843 | 1.282289 |
| Sets | 2 | 0.052899 | 0.078113 | 0.056202 | 0.032489 |
| Windows | 1 | 0.012753 | 0.069201 | 0.014218 | 0.015732 |
| Wide scans | 4 | 0.660653 | 0.064326 | 0.832257 | 0.495641 |
| TPC-H | 22 | 2.463549 | 3.771316 | 2.987109 | 2.125202 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014913 | 0.014616 | 0.014533 | 0.014623 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158672 | 0.156988 | 0.156987 | 0.157210 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000904 | 0.000894 | 0.000890 | 0.000892 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174488 | 0.172498 | 0.172410 | 0.172724 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038062 | 0.039154 | 0.037753 | 0.037716 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.617178 | 10.279146 | 8.413421 | 5.434438 | — | — | — |
| Other work inside `collect()` | 0.075986 | 0.188263 | 0.066560 | 0.061041 | — | — | — |
| Public `collect()` | 5.693164 | 10.467408 | 8.479980 | 5.495479 | 2.318495 | — | — |
| Arrow export | 0.232328 | 0.224455 | 0.229111 | 0.232310 | 0.214507 | — | — |
| Execution through Arrow | 5.925492 | 10.691864 | 8.709091 | 5.727789 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.963554 | 10.731018 | 8.746844 | 5.765506 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.138043 | 10.903516 | 8.919254 | 5.938230 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014913 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158672 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174488 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038062 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.617178 | — | — | — |
| Other work inside `collect()` | 0.075986 | — | — | — |
| Public `collect()` | 5.693164 | 2.318495 | — | — |
| Arrow export | 0.232328 | 0.214507 | — | — |
| Execution through Arrow | 5.925492 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.963554 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.138043 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.404654 | 0.332927 | 1.071728 | 29.2% |
| Direct joins, outer joins and fanout | 22 | 0.996805 | 0.429731 | 0.567074 | 15.5% |
| Grouping and DISTINCT | 30 | 1.194678 | 0.638792 | 0.555887 | 15.1% |
| Repeated inputs and subqueries | 9 | 0.687649 | 0.192092 | 0.495557 | 13.5% |
| Wide scans | 4 | 0.660653 | 0.204993 | 0.455660 | 12.4% |
| Lookups and filters | 19 | 0.382234 | 0.158682 | 0.223552 | 6.1% |
| Decimal and conditional reductions | 2 | 0.208313 | 0.032820 | 0.175493 | 4.8% |
| Top-K | 9 | 0.362915 | 0.263112 | 0.099803 | 2.7% |
| Sets | 2 | 0.052899 | 0.036130 | 0.016769 | 0.5% |
| Windows | 1 | 0.012753 | 0.004359 | 0.008394 | 0.2% |
| **All common answers** | 109 | 5.963554 | 2.293637 | 3.669917 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.72% | 0.003944 | 2.006477 | 0.019159 | 0.001798 | 2.031378 |
| Joins | 24 | 23.51% | 0.003332 | 1.320419 | 0.014340 | 0.001551 | 1.339642 |
| Grouping | 24 | 15.71% | 0.007640 | 0.882439 | 0.013520 | 0.044958 | 0.948558 |
| Wide scans | 4 | 10.79% | 0.005144 | 0.606120 | 0.004447 | 0.044941 | 0.660653 |
| Top-K | 9 | 6.32% | 0.001119 | 0.354876 | 0.006149 | 0.000771 | 0.362915 |
| Distinct | 5 | 3.01% | 0.000601 | 0.169077 | 0.002531 | 0.000313 | 0.172522 |
| Filters | 10 | 2.41% | 0.001520 | 0.135117 | 0.005474 | 0.000622 | 0.142734 |
| Lookups | 9 | 1.41% | 0.014325 | 0.079280 | 0.008699 | 0.137197 | 0.239500 |
| Sets | 2 | 0.91% | 0.000287 | 0.051354 | 0.001135 | 0.000123 | 0.052899 |
| Windows | 1 | 0.21% | 0.000151 | 0.012018 | 0.000531 | 0.000052 | 0.012753 |
| **All common answers** | 109 | 100.00% | 0.038062 | 5.617178 | 0.075986 | 0.232328 | 5.963554 |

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
| Standard (80) | 3.540033 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.031378 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.392143 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.031378 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.339642 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.948558 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.660653 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.362915 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.239500 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172522 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142734 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.052899 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012753 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.031378 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.087716 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.073119 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.838068 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.392143 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.294283 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.246846 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.390502 | 6.429653 | 0.039151 |
| Including session setup | 6.564877 | 6.604141 | 0.039264 |

**Drop** on the SQL-through-Arrow total.
