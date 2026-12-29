## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014624 | 0.014557 | 0.014631 | 0.014626 |
| Context creation | 0.156679 | 0.157448 | 0.156180 | 0.156974 |
| Registration | 0.000893 | 0.000893 | 0.000917 | 0.000905 |
| Session setup | 0.172196 | 0.172898 | 0.171729 | 0.172505 |
| SQL declaration | 0.043182 | 0.045202 | 0.043276 | 0.042718 |
| Engine execution | 4.959838 | 8.275883 | 7.140773 | 4.598264 |
| Other work inside `collect()` | 0.084763 | 0.207825 | 0.075588 | 0.069848 |
| Public `collect()` | 5.044601 | 8.483708 | 7.216361 | 4.668113 |
| Arrow export | 0.280475 | 0.274723 | 0.274379 | 0.286826 |
| Execution through Arrow | 5.325076 | 8.758431 | 7.490740 | 4.954938 |
| **SQL through Arrow** | 5.368258 | 8.803633 | 7.534016 | 4.997656 |
| **With session setup** | 5.540454 | 8.976531 | 7.705745 | 5.170161 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078023 | 0.485631 | 0.325525 | 0.217626 |
| Filters | 10 | 0.128994 | 0.268225 | 0.160950 | 0.081419 |
| Grouping | 25 | 0.755989 | 1.203385 | 1.168096 | 0.765346 |
| Distinct | 5 | 0.057808 | 0.087069 | 0.060843 | 0.038675 |
| Top-K | 9 | 0.327719 | 0.583676 | 0.957633 | 0.452350 |
| Joins | 24 | 1.125389 | 2.250091 | 1.364620 | 1.037773 |
| Sets | 2 | 0.049895 | 0.056399 | 0.048403 | 0.028629 |
| Windows | 1 | 0.011884 | 0.042720 | 0.013610 | 0.014069 |
| Wide scans | 4 | 0.296625 | 0.000709 | 0.451165 | 0.141285 |
| TPC-H | 22 | 2.127514 | 3.297978 | 2.589929 | 1.821093 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237695 | 0.660009 | 0.483247 | 0.382013 |
| Filters | 10 | 0.136587 | 0.283434 | 0.167731 | 0.088053 |
| Grouping | 25 | 0.829815 | 1.292445 | 1.235930 | 0.832815 |
| Distinct | 5 | 0.061338 | 0.094201 | 0.063944 | 0.041648 |
| Top-K | 9 | 0.335794 | 0.608859 | 0.964449 | 0.458358 |
| Joins | 24 | 1.144786 | 2.286498 | 1.382010 | 1.054404 |
| Sets | 2 | 0.051418 | 0.059416 | 0.049779 | 0.030550 |
| Windows | 1 | 0.012587 | 0.044195 | 0.014274 | 0.014696 |
| Wide scans | 4 | 0.350267 | 0.067584 | 0.503419 | 0.196004 |
| TPC-H | 22 | 2.207970 | 3.406993 | 2.669234 | 1.899114 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014624 | 0.014557 | 0.014631 | 0.014626 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156679 | 0.157448 | 0.156180 | 0.156974 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000893 | 0.000893 | 0.000917 | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172196 | 0.172898 | 0.171729 | 0.172505 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038460 | 0.040399 | 0.038482 | 0.038018 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.577040 | 7.751752 | 6.670952 | 4.226893 | — | — | — |
| Other work inside `collect()` | 0.081688 | 0.202377 | 0.072609 | 0.066972 | — | — | — |
| Public `collect()` | 4.658727 | 7.954129 | 6.743562 | 4.293865 | 2.318495 | — | — |
| Arrow export | 0.232233 | 0.227695 | 0.226569 | 0.237863 | 0.214507 | — | — |
| Execution through Arrow | 4.890961 | 8.181824 | 6.970131 | 4.531728 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.929421 | 8.222223 | 7.008613 | 4.569746 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.101617 | 8.395121 | 7.180341 | 4.742251 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014624 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156679 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000893 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172196 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038460 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.577040 | — | — | — |
| Other work inside `collect()` | 0.081688 | — | — | — |
| Public `collect()` | 4.658727 | 2.318495 | — | — |
| Arrow export | 0.232233 | 0.214507 | — | — |
| Execution through Arrow | 4.890961 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.929421 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.101617 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.305385 | 0.332927 | 0.972459 | 36.9% |
| Direct joins, outer joins and fanout | 22 | 0.849653 | 0.429731 | 0.419922 | 15.9% |
| Repeated inputs and subqueries | 9 | 0.528637 | 0.192092 | 0.336544 | 12.8% |
| Grouping and DISTINCT | 30 | 0.914472 | 0.638792 | 0.275680 | 10.5% |
| Lookups and filters | 19 | 0.374282 | 0.158682 | 0.215600 | 8.2% |
| Decimal and conditional reductions | 2 | 0.206925 | 0.032820 | 0.174106 | 6.6% |
| Wide scans | 4 | 0.350267 | 0.204993 | 0.145274 | 5.5% |
| Top-K | 9 | 0.335794 | 0.263112 | 0.072682 | 2.8% |
| Sets | 2 | 0.051418 | 0.036130 | 0.015288 | 0.6% |
| Windows | 1 | 0.012587 | 0.004359 | 0.008228 | 0.3% |
| **All common answers** | 109 | 4.929421 | 2.293637 | 2.635784 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 38.85% | 0.004073 | 1.778356 | 0.019194 | 0.001858 | 1.803481 |
| Joins | 24 | 24.59% | 0.003393 | 1.125389 | 0.014457 | 0.001547 | 1.144786 |
| Grouping | 24 | 15.78% | 0.007749 | 0.722349 | 0.014805 | 0.050564 | 0.795466 |
| Top-K | 9 | 7.16% | 0.001119 | 0.327719 | 0.006186 | 0.000770 | 0.335794 |
| Wide scans | 4 | 6.48% | 0.004983 | 0.296625 | 0.005483 | 0.043177 | 0.350267 |
| Filters | 10 | 2.82% | 0.001494 | 0.128994 | 0.005481 | 0.000618 | 0.136587 |
| Lookups | 9 | 1.70% | 0.014622 | 0.078023 | 0.011838 | 0.133212 | 0.237695 |
| Distinct | 5 | 1.26% | 0.000624 | 0.057808 | 0.002592 | 0.000314 | 0.061338 |
| Sets | 2 | 1.09% | 0.000270 | 0.049895 | 0.001133 | 0.000121 | 0.051418 |
| Windows | 1 | 0.26% | 0.000133 | 0.011884 | 0.000518 | 0.000052 | 0.012587 |
| **All common answers** | 109 | 100.00% | 0.038460 | 4.577040 | 0.081688 | 0.232233 | 4.929421 |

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
| Standard (80) | 2.792110 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.803481 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.333829 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.803481 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.144786 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.795466 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.350267 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.335794 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237695 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.136587 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061338 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051418 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012587 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.803481 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 0.913080 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.875750 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.524578 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.333829 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.258129 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.220573 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.406176 | 5.368258 | -0.037918 |
| Including session setup | 5.579263 | 5.540454 | -0.038809 |

**Retain** on the SQL-through-Arrow total.
