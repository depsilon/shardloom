## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014844 | 0.014611 | 0.014660 | 0.014743 |
| Context creation | 0.158599 | 0.156325 | 0.156317 | 0.159183 |
| Registration | 0.000899 | 0.000898 | 0.000897 | 0.000917 |
| Session setup | 0.174342 | 0.171834 | 0.171874 | 0.174844 |
| SQL declaration | 0.043673 | 0.044861 | 0.043171 | 0.042839 |
| Engine execution | 4.749571 | 8.180929 | 6.839917 | 4.322199 |
| Other work inside `collect()` | 0.084121 | 0.205191 | 0.074198 | 0.068380 |
| Public `collect()` | 4.833692 | 8.386120 | 6.914115 | 4.390580 |
| Arrow export | 0.275931 | 0.271534 | 0.270233 | 0.276244 |
| Execution through Arrow | 5.109623 | 8.657654 | 7.184348 | 4.666824 |
| **SQL through Arrow** | 5.153296 | 8.702515 | 7.227520 | 4.709663 |
| **With session setup** | 5.327638 | 8.874349 | 7.399394 | 4.884507 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076610 | 0.488631 | 0.314756 | 0.206188 |
| Filters | 10 | 0.132398 | 0.269813 | 0.162521 | 0.081860 |
| Grouping | 25 | 0.735607 | 1.174096 | 1.105062 | 0.735442 |
| Distinct | 5 | 0.059366 | 0.089231 | 0.061491 | 0.038543 |
| Top-K | 9 | 0.330394 | 0.586673 | 0.959743 | 0.453071 |
| Joins | 24 | 0.927051 | 2.117926 | 1.117173 | 0.824043 |
| Sets | 2 | 0.050523 | 0.057590 | 0.047645 | 0.028943 |
| Windows | 1 | 0.011977 | 0.044079 | 0.013578 | 0.014644 |
| Wide scans | 4 | 0.295909 | 0.000713 | 0.459495 | 0.142179 |
| TPC-H | 22 | 2.129735 | 3.352177 | 2.598454 | 1.797287 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235182 | 0.659166 | 0.467201 | 0.365426 |
| Filters | 10 | 0.139987 | 0.284777 | 0.169325 | 0.088443 |
| Grouping | 25 | 0.805922 | 1.262168 | 1.172893 | 0.800674 |
| Distinct | 5 | 0.062864 | 0.096415 | 0.064531 | 0.041489 |
| Top-K | 9 | 0.338448 | 0.611554 | 0.966393 | 0.459027 |
| Joins | 24 | 0.946253 | 2.153677 | 1.134322 | 0.840255 |
| Sets | 2 | 0.052027 | 0.060586 | 0.048988 | 0.030803 |
| Windows | 1 | 0.012687 | 0.045553 | 0.014226 | 0.015271 |
| Wide scans | 4 | 0.349310 | 0.066506 | 0.511902 | 0.193552 |
| TPC-H | 22 | 2.210616 | 3.462113 | 2.677739 | 1.874724 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014844 | 0.014611 | 0.014660 | 0.014743 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158599 | 0.156325 | 0.156317 | 0.159183 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000899 | 0.000898 | 0.000897 | 0.000917 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174342 | 0.171834 | 0.171874 | 0.174844 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038592 | 0.039946 | 0.038289 | 0.037681 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.368079 | 7.657622 | 6.376155 | 3.962199 | — | — | — |
| Other work inside `collect()` | 0.080942 | 0.199802 | 0.071320 | 0.065443 | — | — | — |
| Public `collect()` | 4.449021 | 7.857424 | 6.447475 | 4.027641 | 2.318495 | — | — |
| Arrow export | 0.227328 | 0.223225 | 0.222069 | 0.228229 | 0.214507 | — | — |
| Execution through Arrow | 4.676350 | 8.080649 | 6.669544 | 4.255870 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.714942 | 8.120595 | 6.707833 | 4.293551 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.889284 | 8.292429 | 6.879707 | 4.468395 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014844 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158599 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174342 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038592 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.368079 | — | — | — |
| Other work inside `collect()` | 0.080942 | — | — | — |
| Public `collect()` | 4.449021 | 2.318495 | — | — |
| Arrow export | 0.227328 | 0.214507 | — | — |
| Execution through Arrow | 4.676350 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.714942 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.889284 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.209125 | 0.332927 | 0.876199 | 36.2% |
| Repeated inputs and subqueries | 9 | 0.529434 | 0.192092 | 0.337342 | 13.9% |
| Direct joins, outer joins and fanout | 22 | 0.750130 | 0.429731 | 0.320399 | 13.2% |
| Grouping and DISTINCT | 30 | 0.891417 | 0.638792 | 0.252625 | 10.4% |
| Lookups and filters | 19 | 0.375169 | 0.158682 | 0.216486 | 8.9% |
| Decimal and conditional reductions | 2 | 0.207195 | 0.032820 | 0.174375 | 7.2% |
| Wide scans | 4 | 0.349310 | 0.204993 | 0.144317 | 6.0% |
| Top-K | 9 | 0.338448 | 0.263112 | 0.075337 | 3.1% |
| Sets | 2 | 0.052027 | 0.036130 | 0.015897 | 0.7% |
| Windows | 1 | 0.012687 | 0.004359 | 0.008328 | 0.3% |
| **All common answers** | 109 | 4.714942 | 2.293637 | 2.421305 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.80% | 0.003924 | 1.782073 | 0.018972 | 0.001860 | 1.806829 |
| Joins | 24 | 21.22% | 0.003339 | 0.927051 | 0.014341 | 0.001522 | 0.946253 |
| Grouping | 24 | 16.07% | 0.007757 | 0.701777 | 0.014606 | 0.047214 | 0.771354 |
| Top-K | 9 | 7.56% | 0.001121 | 0.330394 | 0.006165 | 0.000767 | 0.338448 |
| Wide scans | 4 | 6.77% | 0.005027 | 0.295909 | 0.005477 | 0.042897 | 0.349310 |
| Filters | 10 | 3.03% | 0.001470 | 0.132398 | 0.005491 | 0.000627 | 0.139987 |
| Lookups | 9 | 1.75% | 0.014939 | 0.076610 | 0.011681 | 0.131952 | 0.235182 |
| Distinct | 5 | 1.36% | 0.000611 | 0.059366 | 0.002566 | 0.000322 | 0.062864 |
| Sets | 2 | 1.16% | 0.000264 | 0.050523 | 0.001120 | 0.000120 | 0.052027 |
| Windows | 1 | 0.27% | 0.000142 | 0.011977 | 0.000522 | 0.000046 | 0.012687 |
| **All common answers** | 109 | 100.00% | 0.038592 | 4.368079 | 0.080942 | 0.227328 | 4.714942 |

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
| Standard (80) | 2.583598 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.806829 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.324515 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.806829 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.946253 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.771354 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.349310 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.338448 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235182 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139987 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062864 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052027 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012687 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.806829 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.858831 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.718592 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.524932 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.324515 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262727 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.218517 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.206247 | 5.153296 | -0.052951 |
| Including session setup | 5.377945 | 5.327638 | -0.050307 |

**Retain** on the SQL-through-Arrow total.
