## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014732 | 0.014419 | 0.014652 | 0.015450 |
| Context creation | 0.158452 | 0.156269 | 0.157282 | 0.162005 |
| Registration | 0.000901 | 0.000893 | 0.000906 | 0.000894 |
| Session setup | 0.174085 | 0.171581 | 0.172840 | 0.178349 |
| SQL declaration | 0.046092 | 0.045708 | 0.044268 | 0.044884 |
| Engine execution | 5.402171 | 8.563047 | 7.465575 | 5.040719 |
| Other work inside `collect()` | 0.091417 | 0.208902 | 0.075480 | 0.070176 |
| Public `collect()` | 5.493588 | 8.771949 | 7.541055 | 5.110895 |
| Arrow export | 0.284747 | 0.275141 | 0.277736 | 0.300992 |
| Execution through Arrow | 5.778335 | 9.047090 | 7.818791 | 5.411887 |
| **SQL through Arrow** | 5.824427 | 9.092798 | 7.863059 | 5.456771 |
| **With session setup** | 5.998512 | 9.264380 | 8.035899 | 5.635119 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079231 | 0.487612 | 0.322704 | 0.233237 |
| Filters | 10 | 0.150560 | 0.277488 | 0.170242 | 0.093345 |
| Grouping | 25 | 0.776545 | 1.193809 | 1.144749 | 0.779014 |
| Distinct | 5 | 0.058160 | 0.088490 | 0.063166 | 0.038247 |
| Top-K | 9 | 0.330369 | 0.588193 | 0.960186 | 0.460338 |
| Joins | 24 | 1.264244 | 2.377797 | 1.424821 | 1.180198 |
| Sets | 2 | 0.050255 | 0.056838 | 0.049024 | 0.029827 |
| Windows | 1 | 0.012001 | 0.042967 | 0.013630 | 0.014542 |
| Wide scans | 4 | 0.513913 | 0.000753 | 0.694151 | 0.347741 |
| TPC-H | 22 | 2.166892 | 3.449101 | 2.622901 | 1.864229 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250075 | 0.659835 | 0.476329 | 0.409339 |
| Filters | 10 | 0.158889 | 0.292841 | 0.177128 | 0.099896 |
| Grouping | 25 | 0.846960 | 1.283162 | 1.212663 | 0.847291 |
| Distinct | 5 | 0.061674 | 0.095641 | 0.066271 | 0.041209 |
| Top-K | 9 | 0.338303 | 0.613585 | 0.966941 | 0.466312 |
| Joins | 24 | 1.283531 | 2.413915 | 1.442383 | 1.196704 |
| Sets | 2 | 0.051855 | 0.059833 | 0.050461 | 0.031664 |
| Windows | 1 | 0.012786 | 0.044443 | 0.014314 | 0.015197 |
| Wide scans | 4 | 0.570646 | 0.067465 | 0.752488 | 0.407112 |
| TPC-H | 22 | 2.249708 | 3.562078 | 2.704082 | 1.942046 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014732 | 0.014419 | 0.014652 | 0.015450 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158452 | 0.156269 | 0.157282 | 0.162005 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000901 | 0.000893 | 0.000906 | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174085 | 0.171581 | 0.172840 | 0.178349 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040987 | 0.040732 | 0.039293 | 0.039835 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.009615 | 8.024281 | 7.002372 | 4.667992 | — | — | — |
| Other work inside `collect()` | 0.088212 | 0.203457 | 0.072546 | 0.067330 | — | — | — |
| Public `collect()` | 5.097827 | 8.227738 | 7.074918 | 4.735321 | 2.318495 | — | — |
| Arrow export | 0.235049 | 0.225583 | 0.227938 | 0.252386 | 0.214507 | — | — |
| Execution through Arrow | 5.332875 | 8.453321 | 7.302856 | 4.987708 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.373862 | 8.494053 | 7.342149 | 5.027543 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.547947 | 8.665634 | 7.514989 | 5.205892 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014732 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158452 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000901 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174085 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040987 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.009615 | — | — | — |
| Other work inside `collect()` | 0.088212 | — | — | — |
| Public `collect()` | 5.097827 | 2.318495 | — | — |
| Arrow export | 0.235049 | 0.214507 | — | — |
| Execution through Arrow | 5.332875 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.373862 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.547947 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.331264 | 0.332927 | 0.998337 | 32.4% |
| Direct joins, outer joins and fanout | 22 | 0.984865 | 0.429731 | 0.555134 | 18.0% |
| Wide scans | 4 | 0.570646 | 0.204993 | 0.365653 | 11.9% |
| Repeated inputs and subqueries | 9 | 0.534381 | 0.192092 | 0.342288 | 11.1% |
| Grouping and DISTINCT | 30 | 0.933035 | 0.638792 | 0.294243 | 9.6% |
| Lookups and filters | 19 | 0.408964 | 0.158682 | 0.250282 | 8.1% |
| Decimal and conditional reductions | 2 | 0.207765 | 0.032820 | 0.174946 | 5.7% |
| Top-K | 9 | 0.338303 | 0.263112 | 0.075191 | 2.4% |
| Sets | 2 | 0.051855 | 0.036130 | 0.015724 | 0.5% |
| Windows | 1 | 0.012786 | 0.004359 | 0.008427 | 0.3% |
| **All common answers** | 109 | 5.373862 | 2.293637 | 3.080225 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.09% | 0.004181 | 1.807986 | 0.019479 | 0.001882 | 1.833528 |
| Joins | 24 | 25.24% | 0.003406 | 1.264244 | 0.014383 | 0.001498 | 1.283531 |
| Grouping | 24 | 14.83% | 0.008026 | 0.742895 | 0.014827 | 0.046826 | 0.812575 |
| Wide scans | 4 | 10.26% | 0.005127 | 0.513913 | 0.005450 | 0.046156 | 0.570646 |
| Top-K | 9 | 6.59% | 0.001094 | 0.330369 | 0.006099 | 0.000740 | 0.338303 |
| Filters | 10 | 3.01% | 0.001721 | 0.150560 | 0.005973 | 0.000635 | 0.158889 |
| Lookups | 9 | 1.58% | 0.016344 | 0.079231 | 0.017658 | 0.136842 | 0.250075 |
| Distinct | 5 | 1.16% | 0.000629 | 0.058160 | 0.002581 | 0.000304 | 0.061674 |
| Sets | 2 | 1.00% | 0.000305 | 0.050255 | 0.001183 | 0.000112 | 0.051855 |
| Windows | 1 | 0.24% | 0.000155 | 0.012001 | 0.000578 | 0.000053 | 0.012786 |
| **All common answers** | 109 | 100.00% | 0.040987 | 5.009615 | 0.088212 | 0.235049 | 5.373862 |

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
| Standard (80) | 3.195921 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.833528 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.344413 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.833528 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.283531 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.812575 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.570646 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.338303 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.250075 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.158889 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061674 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051855 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012786 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.833528 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.029142 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.938525 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.747673 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.344413 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263405 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217175 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.798531 | 5.824427 | 0.025896 |
| Including session setup | 5.970058 | 5.998512 | 0.028454 |

**Drop** on the SQL-through-Arrow total.
