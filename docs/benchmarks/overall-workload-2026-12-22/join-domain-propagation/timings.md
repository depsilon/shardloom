## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014786 | 0.014457 | 0.014744 | 0.014691 |
| Context creation | 0.158247 | 0.155736 | 0.155943 | 0.157098 |
| Registration | 0.000911 | 0.000893 | 0.000891 | 0.000894 |
| Session setup | 0.173945 | 0.171086 | 0.171578 | 0.172684 |
| SQL declaration | 0.042564 | 0.043928 | 0.042149 | 0.042507 |
| Engine execution | 8.783626 | 14.615730 | 12.979810 | 8.256345 |
| Other work inside `collect()` | 0.077282 | 0.190516 | 0.067592 | 0.062159 |
| Public `collect()` | 8.860907 | 14.806245 | 13.047402 | 8.318504 |
| Arrow export | 0.269268 | 0.268437 | 0.270687 | 0.273165 |
| Execution through Arrow | 9.130175 | 15.074682 | 13.318089 | 8.591669 |
| **SQL through Arrow** | 9.172740 | 15.118610 | 13.360238 | 8.634176 |
| **With session setup** | 9.346684 | 15.289696 | 13.531816 | 8.806859 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097715 | 0.548182 | 0.649390 | 0.258700 |
| Filters | 10 | 0.133967 | 0.241089 | 0.185191 | 0.088040 |
| Grouping | 25 | 1.175196 | 1.953551 | 1.629714 | 1.147253 |
| Distinct | 5 | 0.168557 | 0.183452 | 0.206171 | 0.155143 |
| Top-K | 9 | 0.558940 | 1.382174 | 1.796315 | 0.792316 |
| Joins | 24 | 1.328503 | 3.321354 | 1.822345 | 1.270524 |
| Sets | 2 | 0.147666 | 0.154615 | 0.137458 | 0.091114 |
| Windows | 1 | 0.038465 | 0.094343 | 0.040740 | 0.044793 |
| Wide scans | 4 | 0.602352 | 0.001060 | 0.773992 | 0.446906 |
| TPC-H | 22 | 4.532266 | 6.735910 | 5.738493 | 3.961556 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.246560 | 0.713004 | 0.797883 | 0.409273 |
| Filters | 10 | 0.141432 | 0.255712 | 0.191930 | 0.094562 |
| Grouping | 25 | 1.242055 | 2.035705 | 1.693308 | 1.211139 |
| Distinct | 5 | 0.172046 | 0.190615 | 0.209268 | 0.158119 |
| Top-K | 9 | 0.566819 | 1.405455 | 1.802798 | 0.798291 |
| Joins | 24 | 1.347548 | 3.356504 | 1.839150 | 1.286902 |
| Sets | 2 | 0.149124 | 0.157431 | 0.138761 | 0.092382 |
| Windows | 1 | 0.039187 | 0.095677 | 0.041395 | 0.045467 |
| Wide scans | 4 | 0.657232 | 0.065266 | 0.827957 | 0.500420 |
| TPC-H | 22 | 4.610737 | 6.843242 | 5.817788 | 4.037622 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014786 | 0.014457 | 0.014744 | 0.014691 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158247 | 0.155736 | 0.155943 | 0.157098 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000911 | 0.000893 | 0.000891 | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173945 | 0.171086 | 0.171578 | 0.172684 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037516 | 0.039040 | 0.037456 | 0.037837 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.377164 | 14.082545 | 12.492654 | 7.856304 | — | — | — |
| Other work inside `collect()` | 0.075181 | 0.186273 | 0.065664 | 0.060345 | — | — | — |
| Public `collect()` | 8.452345 | 14.268818 | 12.558318 | 7.916649 | 2.318495 | — | — |
| Arrow export | 0.221698 | 0.220670 | 0.221244 | 0.224897 | 0.214507 | — | — |
| Execution through Arrow | 8.674042 | 14.489488 | 12.779562 | 8.141546 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.711558 | 14.528528 | 12.817017 | 8.179383 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.885503 | 14.699615 | 12.988596 | 8.352066 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014786 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158247 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000911 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173945 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037516 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.377164 | — | — | — |
| Other work inside `collect()` | 0.075181 | — | — | — |
| Public `collect()` | 8.452345 | 2.318495 | — | — |
| Arrow export | 0.221698 | 0.214507 | — | — |
| Execution through Arrow | 8.674042 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.711558 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.885503 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.289852 | 0.332927 | 1.956926 | 30.5% |
| Repeated inputs and subqueries | 9 | 1.764773 | 0.192092 | 1.572681 | 24.5% |
| Grouping and DISTINCT | 30 | 1.464649 | 0.638792 | 0.825857 | 12.9% |
| Direct joins, outer joins and fanout | 22 | 1.093676 | 0.429731 | 0.663945 | 10.3% |
| Wide scans | 4 | 0.657232 | 0.204993 | 0.452239 | 7.0% |
| Top-K | 9 | 0.566819 | 0.263112 | 0.303707 | 4.7% |
| Decimal and conditional reductions | 2 | 0.298256 | 0.032820 | 0.265436 | 4.1% |
| Lookups and filters | 19 | 0.387992 | 0.158682 | 0.229310 | 3.6% |
| Sets | 2 | 0.149124 | 0.036130 | 0.112993 | 1.8% |
| Windows | 1 | 0.039187 | 0.004359 | 0.034828 | 0.5% |
| **All common answers** | 109 | 8.711558 | 2.293637 | 6.417921 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 49.64% | 0.003961 | 4.158642 | 0.018757 | 0.001749 | 4.183109 |
| Joins | 24 | 15.86% | 0.003302 | 1.328503 | 0.014221 | 0.001523 | 1.347548 |
| Grouping | 24 | 13.64% | 0.007641 | 1.142358 | 0.013447 | 0.045056 | 1.208502 |
| Wide scans | 4 | 7.19% | 0.004959 | 0.602352 | 0.004435 | 0.045486 | 0.657232 |
| Top-K | 9 | 6.67% | 0.001125 | 0.558940 | 0.006042 | 0.000712 | 0.566819 |
| Distinct | 5 | 2.01% | 0.000616 | 0.168557 | 0.002561 | 0.000311 | 0.172046 |
| Sets | 2 | 1.76% | 0.000265 | 0.147666 | 0.001073 | 0.000120 | 0.149124 |
| Filters | 10 | 1.60% | 0.001461 | 0.133967 | 0.005398 | 0.000607 | 0.141432 |
| Lookups | 9 | 1.17% | 0.014050 | 0.097715 | 0.008717 | 0.126077 | 0.246560 |
| Windows | 1 | 0.46% | 0.000135 | 0.038465 | 0.000529 | 0.000057 | 0.039187 |
| **All common answers** | 109 | 100.00% | 0.037516 | 8.377164 | 0.075181 | 0.221698 | 8.711558 |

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
| TPC-H (21) | 4.183109 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.041187 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.487261 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 4.183109 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.347548 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.208502 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.657232 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566819 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.246560 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172046 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149124 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.141432 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039187 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 4.183109 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.305879 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.093357 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.963247 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.487261 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.356284 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.322419 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 9.475088 | 9.172740 | -0.302348 |
| Including session setup | 9.647415 | 9.346684 | -0.300731 |

**Retain** on the SQL-through-Arrow total.
