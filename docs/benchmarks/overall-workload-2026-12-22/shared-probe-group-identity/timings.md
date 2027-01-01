## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014498 | 0.014608 | 0.014552 | 0.014569 |
| Context creation | 0.156065 | 0.156589 | 0.156093 | 0.157039 |
| Registration | 0.000889 | 0.000901 | 0.000889 | 0.000895 |
| Session setup | 0.171451 | 0.172099 | 0.171534 | 0.172503 |
| SQL declaration | 0.042877 | 0.045320 | 0.043754 | 0.042971 |
| Engine execution | 4.012865 | 6.880716 | 5.388585 | 3.433586 |
| Other work inside `collect()` | 0.085092 | 0.206793 | 0.075956 | 0.070202 |
| Public `collect()` | 4.097957 | 7.087509 | 5.464541 | 3.503789 |
| Arrow export | 0.273492 | 0.272565 | 0.273406 | 0.282739 |
| Execution through Arrow | 4.371449 | 7.360074 | 5.737947 | 3.786528 |
| **SQL through Arrow** | 4.414326 | 7.405393 | 5.781701 | 3.829499 |
| **With session setup** | 4.585777 | 7.577492 | 5.953234 | 4.002002 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079664 | 0.483260 | 0.321862 | 0.200466 |
| Filters | 10 | 0.132706 | 0.263877 | 0.159709 | 0.082514 |
| Grouping | 25 | 0.734841 | 1.164592 | 1.027989 | 0.686831 |
| Distinct | 5 | 0.060098 | 0.088687 | 0.061172 | 0.038559 |
| Top-K | 9 | 0.319089 | 0.576129 | 0.806063 | 0.300151 |
| Joins | 24 | 0.787709 | 1.531147 | 0.946025 | 0.718001 |
| Sets | 2 | 0.050728 | 0.056779 | 0.048126 | 0.028511 |
| Windows | 1 | 0.011898 | 0.042742 | 0.013662 | 0.014256 |
| Wide scans | 4 | 0.301367 | 0.000727 | 0.000436 | 0.135343 |
| TPC-H | 22 | 1.534766 | 2.672777 | 2.003541 | 1.228954 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.236572 | 0.659963 | 0.479337 | 0.362851 |
| Filters | 10 | 0.140322 | 0.278717 | 0.166674 | 0.089105 |
| Grouping | 25 | 0.805104 | 1.251160 | 1.095743 | 0.756866 |
| Distinct | 5 | 0.063517 | 0.095940 | 0.064238 | 0.041462 |
| Top-K | 9 | 0.327242 | 0.601356 | 0.812889 | 0.306222 |
| Joins | 24 | 0.806867 | 1.567378 | 0.963340 | 0.734612 |
| Sets | 2 | 0.052247 | 0.059701 | 0.049510 | 0.030389 |
| Windows | 1 | 0.012625 | 0.044190 | 0.014315 | 0.014899 |
| Wide scans | 4 | 0.354824 | 0.067545 | 0.052574 | 0.186929 |
| TPC-H | 22 | 1.615007 | 2.779443 | 2.083081 | 1.306163 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014498 | 0.014608 | 0.014552 | 0.014569 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156065 | 0.156589 | 0.156093 | 0.157039 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000889 | 0.000901 | 0.000889 | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171451 | 0.172099 | 0.171534 | 0.172503 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038123 | 0.040526 | 0.038844 | 0.038241 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.801031 | 6.582108 | 5.115999 | 3.239722 | — | — | — |
| Other work inside `collect()` | 0.081921 | 0.201292 | 0.072948 | 0.067295 | — | — | — |
| Public `collect()` | 3.882952 | 6.783400 | 5.188947 | 3.307017 | 2.318495 | — | — |
| Arrow export | 0.225639 | 0.227917 | 0.225500 | 0.235158 | 0.214507 | — | — |
| Execution through Arrow | 4.108591 | 7.011317 | 5.414447 | 3.542174 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.146714 | 7.051843 | 5.453290 | 3.580415 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.318166 | 7.223942 | 5.624824 | 3.752918 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014498 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156065 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000889 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171451 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038123 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.801031 | — | — | — |
| Other work inside `collect()` | 0.081921 | — | — | — |
| Public `collect()` | 3.882952 | 2.318495 | — | — |
| Arrow export | 0.225639 | 0.214507 | — | — |
| Execution through Arrow | 4.108591 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.146714 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.318166 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.822397 | 0.332927 | 0.489470 | 26.4% |
| Direct joins, outer joins and fanout | 22 | 0.736590 | 0.429731 | 0.306859 | 16.6% |
| Repeated inputs and subqueries | 9 | 0.457248 | 0.192092 | 0.265156 | 14.3% |
| Grouping and DISTINCT | 30 | 0.881593 | 0.638792 | 0.242801 | 13.1% |
| Lookups and filters | 19 | 0.376894 | 0.158682 | 0.218212 | 11.8% |
| Wide scans | 4 | 0.354824 | 0.204993 | 0.149831 | 8.1% |
| Decimal and conditional reductions | 2 | 0.125055 | 0.032820 | 0.092235 | 5.0% |
| Top-K | 9 | 0.327242 | 0.263112 | 0.064131 | 3.5% |
| Sets | 2 | 0.052247 | 0.036130 | 0.016116 | 0.9% |
| Windows | 1 | 0.012625 | 0.004359 | 0.008266 | 0.4% |
| **All common answers** | 109 | 4.146714 | 2.293637 | 1.853077 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.71% | 0.003936 | 1.357198 | 0.019464 | 0.001793 | 1.382391 |
| Joins | 24 | 20.72% | 0.003333 | 0.787709 | 0.014325 | 0.001500 | 0.806867 |
| Grouping | 24 | 18.43% | 0.007699 | 0.700575 | 0.014779 | 0.047055 | 0.770108 |
| Top-K | 9 | 8.39% | 0.001138 | 0.319089 | 0.006268 | 0.000747 | 0.327242 |
| Wide scans | 4 | 7.93% | 0.005083 | 0.301367 | 0.005541 | 0.042833 | 0.354824 |
| Filters | 10 | 3.49% | 0.001494 | 0.132706 | 0.005494 | 0.000628 | 0.140322 |
| Lookups | 9 | 2.10% | 0.014418 | 0.079664 | 0.011874 | 0.130616 | 0.236572 |
| Distinct | 5 | 1.58% | 0.000612 | 0.060098 | 0.002516 | 0.000292 | 0.063517 |
| Sets | 2 | 1.33% | 0.000264 | 0.050728 | 0.001132 | 0.000122 | 0.052247 |
| Windows | 1 | 0.31% | 0.000145 | 0.011898 | 0.000529 | 0.000053 | 0.012625 |
| **All common answers** | 109 | 100.00% | 0.038123 | 3.801031 | 0.081921 | 0.225639 | 4.146714 |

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
| Standard (80) | 2.440721 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.382391 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.323603 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.382391 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.806867 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.770108 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.354824 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.327242 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.236572 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.140322 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063517 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052247 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012625 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.382391 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.859245 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.577962 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.523859 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.323603 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.265421 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214235 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.414326 | 0.072664 |
| Including session setup | 4.511398 | 4.585777 | 0.074379 |

**Drop** on the SQL-through-Arrow total.
