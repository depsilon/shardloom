## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014674 | 0.014430 | 0.014620 | 0.014663 |
| Context creation | 0.157115 | 0.157021 | 0.156388 | 0.158103 |
| Registration | 0.000899 | 0.000906 | 0.000889 | 0.000906 |
| Session setup | 0.172689 | 0.172357 | 0.171896 | 0.173671 |
| SQL declaration | 0.043223 | 0.045156 | 0.043398 | 0.043107 |
| Engine execution | 4.116278 | 6.821087 | 5.516996 | 3.477336 |
| Other work inside `collect()` | 0.084476 | 0.205831 | 0.075416 | 0.069544 |
| Public `collect()` | 4.200753 | 7.026918 | 5.592412 | 3.546879 |
| Arrow export | 0.273149 | 0.269747 | 0.271236 | 0.275414 |
| Execution through Arrow | 4.473902 | 7.296666 | 5.863648 | 3.822293 |
| **SQL through Arrow** | 4.517125 | 7.341822 | 5.907046 | 3.865400 |
| **With session setup** | 4.689814 | 7.514179 | 6.078942 | 4.039071 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076824 | 0.487417 | 0.322239 | 0.204189 |
| Filters | 10 | 0.130336 | 0.268476 | 0.158896 | 0.081390 |
| Grouping | 25 | 0.727061 | 1.164116 | 1.029958 | 0.680556 |
| Distinct | 5 | 0.059028 | 0.087996 | 0.060601 | 0.038244 |
| Top-K | 9 | 0.316651 | 0.574977 | 0.811301 | 0.304103 |
| Joins | 24 | 0.861108 | 1.436394 | 1.009859 | 0.724213 |
| Sets | 2 | 0.051080 | 0.057577 | 0.048253 | 0.029094 |
| Windows | 1 | 0.011980 | 0.042838 | 0.013720 | 0.014278 |
| Wide scans | 4 | 0.303424 | 0.000723 | 0.000431 | 0.137194 |
| TPC-H | 22 | 1.578786 | 2.700573 | 2.061739 | 1.264076 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234121 | 0.658088 | 0.475195 | 0.364622 |
| Filters | 10 | 0.137880 | 0.283470 | 0.165723 | 0.087975 |
| Grouping | 25 | 0.797468 | 1.252548 | 1.098087 | 0.745858 |
| Distinct | 5 | 0.062425 | 0.095232 | 0.063656 | 0.041192 |
| Top-K | 9 | 0.324647 | 0.599998 | 0.818156 | 0.310098 |
| Joins | 24 | 0.880104 | 1.472346 | 1.027246 | 0.740633 |
| Sets | 2 | 0.052573 | 0.060499 | 0.049663 | 0.030949 |
| Windows | 1 | 0.012731 | 0.044306 | 0.014395 | 0.014889 |
| Wide scans | 4 | 0.356885 | 0.066844 | 0.054125 | 0.189172 |
| TPC-H | 22 | 1.658292 | 2.808492 | 2.140801 | 1.340010 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014674 | 0.014430 | 0.014620 | 0.014663 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157115 | 0.157021 | 0.156388 | 0.158103 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000899 | 0.000906 | 0.000889 | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172689 | 0.172357 | 0.171896 | 0.173671 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038350 | 0.040390 | 0.038573 | 0.038161 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.909682 | 6.518397 | 5.240766 | 3.284730 | — | — | — |
| Other work inside `collect()` | 0.081318 | 0.200354 | 0.072416 | 0.066594 | — | — | — |
| Public `collect()` | 3.991000 | 6.718751 | 5.313181 | 3.351325 | 2.318495 | — | — |
| Arrow export | 0.226123 | 0.223237 | 0.223561 | 0.228876 | 0.214507 | — | — |
| Execution through Arrow | 4.217123 | 6.941988 | 5.536743 | 3.580200 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.255473 | 6.982378 | 5.575316 | 3.618362 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.428161 | 7.154735 | 5.747212 | 3.792033 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014674 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157115 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172689 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038350 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.909682 | — | — | — |
| Other work inside `collect()` | 0.081318 | — | — | — |
| Public `collect()` | 3.991000 | 2.318495 | — | — |
| Arrow export | 0.226123 | 0.214507 | — | — |
| Execution through Arrow | 4.217123 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.255473 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.428161 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.908960 | 0.332927 | 0.576034 | 29.4% |
| Direct joins, outer joins and fanout | 22 | 0.731807 | 0.429731 | 0.302076 | 15.4% |
| Repeated inputs and subqueries | 9 | 0.463219 | 0.192092 | 0.271126 | 13.8% |
| Grouping and DISTINCT | 30 | 0.872512 | 0.638792 | 0.233720 | 11.9% |
| Lookups and filters | 19 | 0.372002 | 0.158682 | 0.213319 | 10.9% |
| Wide scans | 4 | 0.356885 | 0.204993 | 0.151892 | 7.7% |
| Decimal and conditional reductions | 2 | 0.160138 | 0.032820 | 0.127319 | 6.5% |
| Top-K | 9 | 0.324647 | 0.263112 | 0.061535 | 3.1% |
| Sets | 2 | 0.052573 | 0.036130 | 0.016442 | 0.8% |
| Windows | 1 | 0.012731 | 0.004359 | 0.008372 | 0.4% |
| **All common answers** | 109 | 4.255473 | 2.293637 | 1.961836 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.98% | 0.003954 | 1.406789 | 0.019368 | 0.001831 | 1.431942 |
| Joins | 24 | 22.03% | 0.003306 | 0.861108 | 0.014195 | 0.001494 | 0.880104 |
| Grouping | 24 | 17.71% | 0.007887 | 0.692462 | 0.014611 | 0.047204 | 0.762164 |
| Top-K | 9 | 8.10% | 0.001097 | 0.316651 | 0.006166 | 0.000733 | 0.324647 |
| Wide scans | 4 | 7.76% | 0.005077 | 0.303424 | 0.005504 | 0.042880 | 0.356885 |
| Filters | 10 | 3.33% | 0.001474 | 0.130336 | 0.005436 | 0.000633 | 0.137880 |
| Lookups | 9 | 1.96% | 0.014548 | 0.076824 | 0.011876 | 0.130874 | 0.234121 |
| Distinct | 5 | 1.51% | 0.000593 | 0.059028 | 0.002502 | 0.000302 | 0.062425 |
| Sets | 2 | 1.31% | 0.000263 | 0.051080 | 0.001112 | 0.000119 | 0.052573 |
| Windows | 1 | 0.31% | 0.000150 | 0.011980 | 0.000548 | 0.000052 | 0.012731 |
| **All common answers** | 109 | 100.00% | 0.038350 | 3.909682 | 0.081318 | 0.226123 | 4.255473 |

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
| Standard (80) | 2.498981 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.431942 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.324549 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.431942 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.880104 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.762164 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.356885 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.324647 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234121 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137880 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062425 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052573 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012731 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.431942 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.849413 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.647287 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.524034 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.324549 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.264432 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213816 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.485699 | 4.517125 | 0.031427 |
| Including session setup | 4.659819 | 4.689814 | 0.029995 |

**Drop** on the SQL-through-Arrow total.
