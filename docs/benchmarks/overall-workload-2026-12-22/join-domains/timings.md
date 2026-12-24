## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014803 | 0.014672 | 0.014387 | 0.014720 |
| Context creation | 0.157478 | 0.155398 | 0.155837 | 0.158102 |
| Registration | 0.000902 | 0.000893 | 0.000901 | 0.000906 |
| Session setup | 0.173183 | 0.170964 | 0.171125 | 0.173728 |
| SQL declaration | 0.042452 | 0.043688 | 0.042766 | 0.042652 |
| Engine execution | 12.774813 | 19.359215 | 16.763039 | 11.536278 |
| Other work inside `collect()` | 0.078389 | 0.194344 | 0.069273 | 0.062557 |
| Public `collect()` | 12.853202 | 19.553559 | 16.832312 | 11.598835 |
| Arrow export | 0.275776 | 0.269864 | 0.272722 | 0.275573 |
| Execution through Arrow | 13.128978 | 19.823423 | 17.105034 | 11.874408 |
| **SQL through Arrow** | 13.171430 | 19.867111 | 17.147800 | 11.917060 |
| **With session setup** | 13.344612 | 20.038075 | 17.318925 | 12.090787 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.099125 | 0.554298 | 0.650822 | 0.251486 |
| Filters | 10 | 0.134625 | 0.239685 | 0.185544 | 0.087230 |
| Grouping | 25 | 1.172918 | 1.971638 | 1.653824 | 1.150268 |
| Distinct | 5 | 0.162195 | 0.184265 | 0.198945 | 0.148091 |
| Top-K | 9 | 1.108249 | 1.393364 | 1.815340 | 0.795312 |
| Joins | 24 | 1.338101 | 3.298388 | 1.859716 | 1.271415 |
| Sets | 2 | 0.352398 | 0.156933 | 0.339613 | 0.289590 |
| Windows | 1 | 0.039816 | 0.095849 | 0.041401 | 0.043124 |
| Wide scans | 4 | 0.602437 | 0.001088 | 0.781180 | 0.435764 |
| TPC-H | 22 | 7.764948 | 11.463706 | 9.236653 | 7.063998 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.249310 | 0.719025 | 0.800994 | 0.402632 |
| Filters | 10 | 0.142144 | 0.254590 | 0.192398 | 0.093714 |
| Grouping | 25 | 1.241024 | 2.055129 | 1.718587 | 1.214987 |
| Distinct | 5 | 0.165598 | 0.191612 | 0.202025 | 0.151140 |
| Top-K | 9 | 1.116132 | 1.416864 | 1.822035 | 0.801185 |
| Joins | 24 | 1.356976 | 3.334257 | 1.877031 | 1.287807 |
| Sets | 2 | 0.353879 | 0.159718 | 0.340990 | 0.290925 |
| Windows | 1 | 0.040571 | 0.097264 | 0.042047 | 0.043793 |
| Wide scans | 4 | 0.657572 | 0.065109 | 0.835766 | 0.489217 |
| TPC-H | 22 | 7.848225 | 11.573542 | 9.315929 | 7.141660 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014803 | 0.014672 | 0.014387 | 0.014720 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157478 | 0.155398 | 0.155837 | 0.158102 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000902 | 0.000893 | 0.000901 | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173183 | 0.170964 | 0.171125 | 0.173728 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037657 | 0.038886 | 0.037947 | 0.037610 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.168291 | 18.628859 | 16.047121 | 10.916931 | — | — | — |
| Other work inside `collect()` | 0.076224 | 0.190062 | 0.067280 | 0.060643 | — | — | — |
| Public `collect()` | 12.244515 | 18.818922 | 16.114401 | 10.977574 | 2.318495 | — | — |
| Arrow export | 0.224064 | 0.220477 | 0.223924 | 0.226109 | 0.214507 | — | — |
| Execution through Arrow | 12.468579 | 19.039399 | 16.338325 | 11.203683 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 12.506235 | 19.078285 | 16.376272 | 11.241292 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 12.679418 | 19.249249 | 16.547397 | 11.415020 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014803 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157478 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173183 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037657 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.168291 | — | — | — |
| Other work inside `collect()` | 0.076224 | — | — | — |
| Public `collect()` | 12.244515 | 2.318495 | — | — |
| Arrow export | 0.224064 | 0.214507 | — | — |
| Execution through Arrow | 12.468579 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 12.506235 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 12.679418 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 59.10% | 0.004183 | 7.191930 | 0.019314 | 0.001828 | 7.217255 |
| Joins | 24 | 11.00% | 0.003202 | 1.338101 | 0.014154 | 0.001518 | 1.356976 |
| Grouping | 24 | 9.36% | 0.007637 | 1.139414 | 0.013658 | 0.046092 | 1.206800 |
| Top-K | 9 | 9.11% | 0.001105 | 1.108249 | 0.006045 | 0.000733 | 1.116132 |
| Wide scans | 4 | 4.95% | 0.004924 | 0.602437 | 0.004499 | 0.045712 | 0.657572 |
| Sets | 2 | 2.90% | 0.000259 | 0.352398 | 0.001098 | 0.000125 | 0.353879 |
| Distinct | 5 | 1.33% | 0.000580 | 0.162195 | 0.002513 | 0.000310 | 0.165598 |
| Filters | 10 | 1.11% | 0.001474 | 0.134625 | 0.005424 | 0.000620 | 0.142144 |
| Lookups | 9 | 0.81% | 0.014141 | 0.099125 | 0.008973 | 0.127071 | 0.249310 |
| Windows | 1 | 0.33% | 0.000153 | 0.039816 | 0.000546 | 0.000055 | 0.040571 |
| **All common answers** | 109 | 100.00% | 0.037657 | 12.168291 | 0.076224 | 0.224064 | 12.506235 |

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
| TPC-H (21) | 7.217255 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.802559 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.486422 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.217255 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.356976 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.206800 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.116132 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.657572 | 0.245560 | 0.386887 | 0.254965 |
| Sets (2) | 0.353879 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.249310 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.165598 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142144 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040571 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.217255 | 0.552114 | 0.697298 | 0.739641 |
| Projection & width (12) | 1.512396 | 0.436603 | 0.714045 | 0.591200 |
| Distribution sensitivity (33) | 1.306151 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.100407 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.486422 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.442875 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.440730 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 13.411855 | 13.171430 | -0.240425 |
| Including session setup | 13.585175 | 13.344612 | -0.240563 |

**Retain** on the SQL-through-Arrow total.
