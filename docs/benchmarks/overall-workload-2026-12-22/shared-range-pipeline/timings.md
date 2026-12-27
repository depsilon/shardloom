## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014647 | 0.014709 | 0.014510 | 0.014632 |
| Context creation | 0.156936 | 0.158658 | 0.156770 | 0.156850 |
| Registration | 0.000897 | 0.000899 | 0.000893 | 0.000894 |
| Session setup | 0.172480 | 0.174266 | 0.172173 | 0.172375 |
| SQL declaration | 0.042390 | 0.044507 | 0.042737 | 0.042440 |
| Engine execution | 6.021288 | 10.759327 | 8.775908 | 5.792571 |
| Other work inside `collect()` | 0.078329 | 0.195004 | 0.069148 | 0.063146 |
| Public `collect()` | 6.099617 | 10.954330 | 8.845055 | 5.855717 |
| Arrow export | 0.276023 | 0.275473 | 0.271541 | 0.280370 |
| Execution through Arrow | 6.375640 | 11.229803 | 9.116597 | 6.136087 |
| **SQL through Arrow** | 6.418030 | 11.274310 | 9.159333 | 6.178527 |
| **With session setup** | 6.590510 | 11.448577 | 9.331506 | 6.350902 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078334 | 0.452953 | 0.318037 | 0.210565 |
| Filters | 10 | 0.135048 | 0.240480 | 0.184612 | 0.085704 |
| Grouping | 25 | 0.916050 | 1.685648 | 1.418340 | 0.931771 |
| Distinct | 5 | 0.168642 | 0.182766 | 0.195773 | 0.153980 |
| Top-K | 9 | 0.351974 | 1.198005 | 1.128861 | 0.635301 |
| Joins | 24 | 1.332153 | 3.267335 | 1.766394 | 1.252152 |
| Sets | 2 | 0.049670 | 0.075605 | 0.050528 | 0.029326 |
| Windows | 1 | 0.011960 | 0.067914 | 0.014048 | 0.014120 |
| Wide scans | 4 | 0.602746 | 0.000739 | 0.781701 | 0.449949 |
| TPC-H | 22 | 2.374710 | 3.587881 | 2.917613 | 2.029704 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.232663 | 0.626086 | 0.468052 | 0.368519 |
| Filters | 10 | 0.142671 | 0.255598 | 0.191436 | 0.092312 |
| Grouping | 25 | 0.985788 | 1.768661 | 1.483418 | 0.995470 |
| Distinct | 5 | 0.172164 | 0.189981 | 0.198847 | 0.157052 |
| Top-K | 9 | 0.359927 | 1.221638 | 1.135594 | 0.641222 |
| Joins | 24 | 1.351334 | 3.303186 | 1.783443 | 1.268389 |
| Sets | 2 | 0.051230 | 0.078471 | 0.051861 | 0.031228 |
| Windows | 1 | 0.012679 | 0.069313 | 0.014707 | 0.014758 |
| Wide scans | 4 | 0.656229 | 0.065756 | 0.836502 | 0.503986 |
| TPC-H | 22 | 2.453345 | 3.695620 | 2.995473 | 2.105591 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014647 | 0.014709 | 0.014510 | 0.014632 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156936 | 0.158658 | 0.156770 | 0.156850 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000897 | 0.000899 | 0.000893 | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172480 | 0.174266 | 0.172173 | 0.172375 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037675 | 0.039892 | 0.038092 | 0.037809 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.612851 | 10.242429 | 8.291191 | 5.385442 | — | — | — |
| Other work inside `collect()` | 0.076209 | 0.190621 | 0.067140 | 0.061312 | — | — | — |
| Public `collect()` | 5.689061 | 10.433049 | 8.358331 | 5.446754 | 2.318495 | — | — |
| Arrow export | 0.228277 | 0.227722 | 0.223895 | 0.232100 | 0.214507 | — | — |
| Execution through Arrow | 5.917338 | 10.660772 | 8.582226 | 5.678854 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.955012 | 10.700664 | 8.620318 | 5.716663 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.127493 | 10.874930 | 8.792491 | 5.889037 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014647 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156936 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172480 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037675 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.612851 | — | — | — |
| Other work inside `collect()` | 0.076209 | — | — | — |
| Public `collect()` | 5.689061 | 2.318495 | — | — |
| Arrow export | 0.228277 | 0.214507 | — | — |
| Execution through Arrow | 5.917338 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.955012 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.127493 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.396710 | 0.332927 | 1.063784 | 29.1% |
| Direct joins, outer joins and fanout | 22 | 1.006714 | 0.429731 | 0.576983 | 15.8% |
| Grouping and DISTINCT | 30 | 1.205971 | 0.638792 | 0.567179 | 15.5% |
| Repeated inputs and subqueries | 9 | 0.682962 | 0.192092 | 0.490870 | 13.4% |
| Wide scans | 4 | 0.656229 | 0.204993 | 0.451236 | 12.3% |
| Lookups and filters | 19 | 0.375334 | 0.158682 | 0.216652 | 5.9% |
| Decimal and conditional reductions | 2 | 0.207256 | 0.032820 | 0.174436 | 4.8% |
| Top-K | 9 | 0.359927 | 0.263112 | 0.096816 | 2.6% |
| Sets | 2 | 0.051230 | 0.036130 | 0.015099 | 0.4% |
| Windows | 1 | 0.012679 | 0.004359 | 0.008320 | 0.2% |
| **All common answers** | 109 | 5.955012 | 2.293637 | 3.661375 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.65% | 0.003918 | 2.001204 | 0.019070 | 0.001787 | 2.025980 |
| Joins | 24 | 23.73% | 0.003389 | 1.332153 | 0.014255 | 0.001538 | 1.351334 |
| Grouping | 24 | 15.70% | 0.007585 | 0.881120 | 0.013633 | 0.047798 | 0.950136 |
| Wide scans | 4 | 10.74% | 0.004949 | 0.602746 | 0.004551 | 0.043983 | 0.656229 |
| Top-K | 9 | 6.27% | 0.001102 | 0.351974 | 0.006102 | 0.000749 | 0.359927 |
| Distinct | 5 | 3.00% | 0.000628 | 0.168642 | 0.002590 | 0.000304 | 0.172164 |
| Filters | 10 | 2.41% | 0.001515 | 0.135048 | 0.005469 | 0.000639 | 0.142671 |
| Lookups | 9 | 1.40% | 0.014161 | 0.078334 | 0.008869 | 0.131299 | 0.232663 |
| Sets | 2 | 0.88% | 0.000289 | 0.049670 | 0.001146 | 0.000124 | 0.051230 |
| Windows | 1 | 0.21% | 0.000139 | 0.011960 | 0.000524 | 0.000057 | 0.012679 |
| **All common answers** | 109 | 100.00% | 0.037675 | 5.612851 | 0.076209 | 0.228277 | 5.955012 |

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
| Standard (80) | 3.529346 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.025980 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.399687 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.025980 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.351334 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.950136 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.656229 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.359927 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.232663 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172164 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142671 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.051230 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012679 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.025980 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.095529 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.065651 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.831350 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.399687 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.292045 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.244771 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.390502 | 6.418030 | 0.027528 |
| Including session setup | 6.564877 | 6.590510 | 0.025633 |

**Drop** on the SQL-through-Arrow total.
