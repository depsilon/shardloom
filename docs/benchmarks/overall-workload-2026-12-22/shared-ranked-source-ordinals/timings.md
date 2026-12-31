## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015311 | 0.015006 | 0.014664 | 0.014850 |
| Context creation | 0.163963 | 0.161744 | 0.160761 | 0.160337 |
| Registration | 0.000967 | 0.000935 | 0.000923 | 0.000922 |
| Session setup | 0.180242 | 0.177685 | 0.176348 | 0.176108 |
| SQL declaration | 0.047109 | 0.047270 | 0.045077 | 0.045015 |
| Engine execution | 4.359209 | 7.144666 | 5.821233 | 3.772416 |
| Other work inside `collect()` | 0.090326 | 0.213663 | 0.079467 | 0.073844 |
| Public `collect()` | 4.449535 | 7.358329 | 5.900700 | 3.846260 |
| Arrow export | 0.290787 | 0.281280 | 0.284765 | 0.296882 |
| Execution through Arrow | 4.740321 | 7.639609 | 6.185465 | 4.143142 |
| **SQL through Arrow** | 4.787430 | 7.686879 | 6.230542 | 4.188157 |
| **With session setup** | 4.967672 | 7.864565 | 6.406890 | 4.364265 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.082240 | 0.497589 | 0.329086 | 0.225555 |
| Filters | 10 | 0.133555 | 0.273107 | 0.164116 | 0.082710 |
| Grouping | 25 | 0.748009 | 1.183100 | 1.050907 | 0.698072 |
| Distinct | 5 | 0.061065 | 0.090167 | 0.061669 | 0.040042 |
| Top-K | 9 | 0.318587 | 0.581247 | 0.828644 | 0.321984 |
| Joins | 24 | 0.957275 | 1.648078 | 1.174961 | 0.843325 |
| Sets | 2 | 0.051815 | 0.058921 | 0.049607 | 0.029931 |
| Windows | 1 | 0.012239 | 0.043643 | 0.013904 | 0.014407 |
| Wide scans | 4 | 0.313460 | 0.000728 | 0.000459 | 0.147479 |
| TPC-H | 22 | 1.680962 | 2.768086 | 2.147881 | 1.368911 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.248512 | 0.677992 | 0.490154 | 0.397227 |
| Filters | 10 | 0.141807 | 0.288884 | 0.171517 | 0.089776 |
| Grouping | 25 | 0.822802 | 1.274252 | 1.121976 | 0.771866 |
| Distinct | 5 | 0.064928 | 0.097532 | 0.064991 | 0.043227 |
| Top-K | 9 | 0.327352 | 0.607090 | 0.835911 | 0.328735 |
| Joins | 24 | 0.978346 | 1.685811 | 1.194205 | 0.861564 |
| Sets | 2 | 0.053513 | 0.062170 | 0.051091 | 0.031910 |
| Windows | 1 | 0.013089 | 0.045184 | 0.014600 | 0.015124 |
| Wide scans | 4 | 0.372996 | 0.068816 | 0.056679 | 0.200810 |
| TPC-H | 22 | 1.764085 | 2.879149 | 2.229419 | 1.447917 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015311 | 0.015006 | 0.014664 | 0.014850 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.163963 | 0.161744 | 0.160761 | 0.160337 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000967 | 0.000935 | 0.000923 | 0.000922 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.180242 | 0.177685 | 0.176348 | 0.176108 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.042196 | 0.042324 | 0.040162 | 0.040136 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.147487 | 6.835880 | 5.545188 | 3.576315 | — | — | — |
| Other work inside `collect()` | 0.087109 | 0.208152 | 0.076450 | 0.070913 | — | — | — |
| Public `collect()` | 4.234596 | 7.044033 | 5.621638 | 3.647228 | 2.318495 | — | — |
| Arrow export | 0.241452 | 0.233825 | 0.235856 | 0.248203 | 0.214507 | — | — |
| Execution through Arrow | 4.476048 | 7.277858 | 5.857494 | 3.895432 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.518244 | 7.320183 | 5.897656 | 3.935568 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.698486 | 7.497868 | 6.074004 | 4.111676 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015311 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.163963 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000967 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.180242 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.042196 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.147487 | — | — | — |
| Other work inside `collect()` | 0.087109 | — | — | — |
| Public `collect()` | 4.234596 | 2.318495 | — | — |
| Arrow export | 0.241452 | 0.214507 | — | — |
| Execution through Arrow | 4.476048 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.518244 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.698486 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.056657 | 0.332927 | 0.723731 | 32.5% |
| Direct joins, outer joins and fanout | 22 | 0.773580 | 0.429731 | 0.343849 | 15.5% |
| Repeated inputs and subqueries | 9 | 0.469033 | 0.192092 | 0.276941 | 12.4% |
| Grouping and DISTINCT | 30 | 0.902222 | 0.638792 | 0.263430 | 11.8% |
| Lookups and filters | 19 | 0.390319 | 0.158682 | 0.231637 | 10.4% |
| Wide scans | 4 | 0.372996 | 0.204993 | 0.168003 | 7.6% |
| Decimal and conditional reductions | 2 | 0.159483 | 0.032820 | 0.126664 | 5.7% |
| Top-K | 9 | 0.327352 | 0.263112 | 0.064240 | 2.9% |
| Sets | 2 | 0.053513 | 0.036130 | 0.017383 | 0.8% |
| Windows | 1 | 0.013089 | 0.004359 | 0.008730 | 0.4% |
| **All common answers** | 109 | 4.518244 | 2.293637 | 2.224607 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.27% | 0.004237 | 1.504382 | 0.020264 | 0.001964 | 1.530847 |
| Joins | 24 | 23.08% | 0.003769 | 0.957275 | 0.015591 | 0.001710 | 0.978346 |
| Grouping | 24 | 17.19% | 0.008445 | 0.712868 | 0.015998 | 0.049543 | 0.786854 |
| Top-K | 9 | 7.68% | 0.001290 | 0.318587 | 0.006666 | 0.000808 | 0.327352 |
| Wide scans | 4 | 7.56% | 0.005512 | 0.313460 | 0.005823 | 0.048200 | 0.372996 |
| Filters | 10 | 3.22% | 0.001627 | 0.133555 | 0.005942 | 0.000683 | 0.141807 |
| Lookups | 9 | 1.98% | 0.016117 | 0.082240 | 0.012147 | 0.138007 | 0.248512 |
| Distinct | 5 | 1.47% | 0.000713 | 0.061065 | 0.002817 | 0.000333 | 0.064928 |
| Sets | 2 | 1.25% | 0.000322 | 0.051815 | 0.001246 | 0.000130 | 0.053513 |
| Windows | 1 | 0.30% | 0.000163 | 0.012239 | 0.000614 | 0.000074 | 0.013089 |
| **All common answers** | 109 | 100.00% | 0.042196 | 4.147487 | 0.087109 | 0.241452 | 4.518244 |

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
| Standard (80) | 2.657359 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.530847 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.330037 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.530847 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.978346 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.786854 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.372996 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.327352 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.248512 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.141807 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.064928 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.053513 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013089 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.530847 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.879924 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.743882 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.540166 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.330037 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.272475 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.220912 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.589339 | 4.787430 | 0.198091 |
| Including session setup | 4.757814 | 4.967672 | 0.209858 |

**Drop** on the SQL-through-Arrow total.
