## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014798 | 0.014778 | 0.014620 | 0.014744 |
| Context creation | 0.157658 | 0.157371 | 0.156812 | 0.158598 |
| Registration | 0.000907 | 0.000896 | 0.000893 | 0.000912 |
| Session setup | 0.173363 | 0.173045 | 0.172325 | 0.174254 |
| SQL declaration | 0.042870 | 0.044421 | 0.042685 | 0.043049 |
| Engine execution | 9.158833 | 16.115739 | 13.447043 | 8.608225 |
| Other work inside `collect()` | 0.077748 | 0.192213 | 0.067285 | 0.062004 |
| Public `collect()` | 9.236581 | 16.307951 | 13.514328 | 8.670229 |
| Arrow export | 0.272559 | 0.272933 | 0.273685 | 0.270976 |
| Execution through Arrow | 9.509139 | 16.580885 | 13.788012 | 8.941205 |
| **SQL through Arrow** | 9.552010 | 16.625305 | 13.830697 | 8.984253 |
| **With session setup** | 9.725373 | 16.798350 | 14.003022 | 9.158507 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.099489 | 0.551640 | 0.653009 | 0.253243 |
| Filters | 10 | 0.133709 | 0.239827 | 0.183622 | 0.085997 |
| Grouping | 25 | 1.174996 | 1.971377 | 1.646825 | 1.142114 |
| Distinct | 5 | 0.169616 | 0.185735 | 0.207303 | 0.153093 |
| Top-K | 9 | 0.557737 | 1.391099 | 1.798378 | 0.795443 |
| Joins | 24 | 1.330683 | 3.346479 | 1.843778 | 1.253292 |
| Sets | 2 | 0.139540 | 0.154939 | 0.137028 | 0.089969 |
| Windows | 1 | 0.041781 | 0.099546 | 0.041798 | 0.044030 |
| Wide scans | 4 | 0.601507 | 0.001043 | 0.782962 | 0.434505 |
| TPC-H | 22 | 4.909776 | 8.174054 | 6.152340 | 4.356539 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.249406 | 0.716940 | 0.801445 | 0.402268 |
| Filters | 10 | 0.141020 | 0.254619 | 0.190327 | 0.092480 |
| Grouping | 25 | 1.242502 | 2.055100 | 1.710954 | 1.205382 |
| Distinct | 5 | 0.173200 | 0.193116 | 0.210348 | 0.156080 |
| Top-K | 9 | 0.565553 | 1.414514 | 1.805029 | 0.801346 |
| Joins | 24 | 1.349851 | 3.381940 | 1.860427 | 1.269795 |
| Sets | 2 | 0.140988 | 0.157718 | 0.138347 | 0.091237 |
| Windows | 1 | 0.042559 | 0.100944 | 0.042449 | 0.044718 |
| Wide scans | 4 | 0.656753 | 0.064728 | 0.837224 | 0.487765 |
| TPC-H | 22 | 4.990178 | 8.285686 | 6.234146 | 4.433183 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014798 | 0.014778 | 0.014620 | 0.014744 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157658 | 0.157371 | 0.156812 | 0.158598 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000907 | 0.000896 | 0.000893 | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173363 | 0.173045 | 0.172325 | 0.174254 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037921 | 0.039723 | 0.037791 | 0.037879 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.752503 | 15.582381 | 12.955107 | 8.203478 | — | — | — |
| Other work inside `collect()` | 0.075612 | 0.187969 | 0.065376 | 0.060158 | — | — | — |
| Public `collect()` | 8.828115 | 15.770350 | 13.020483 | 8.263637 | 2.318495 | — | — |
| Arrow export | 0.223228 | 0.221158 | 0.221976 | 0.222499 | 0.214507 | — | — |
| Execution through Arrow | 9.051343 | 15.991508 | 13.242459 | 8.486136 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.089264 | 16.031231 | 13.280250 | 8.524015 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.262627 | 16.204276 | 13.452575 | 8.698269 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014798 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157658 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173363 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037921 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.752503 | — | — | — |
| Other work inside `collect()` | 0.075612 | — | — | — |
| Public `collect()` | 8.828115 | 2.318495 | — | — |
| Arrow export | 0.223228 | 0.214507 | — | — |
| Execution through Arrow | 9.051343 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.089264 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.262627 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.480317 | 0.332927 | 2.147390 | 31.6% |
| Repeated inputs and subqueries | 9 | 1.959343 | 0.192092 | 1.767251 | 26.0% |
| Grouping and DISTINCT | 30 | 1.465518 | 0.638792 | 0.826726 | 12.2% |
| Direct joins, outer joins and fanout | 22 | 1.092342 | 0.429731 | 0.662611 | 9.8% |
| Wide scans | 4 | 0.656753 | 0.204993 | 0.451760 | 6.6% |
| Top-K | 9 | 0.565553 | 0.263112 | 0.302441 | 4.5% |
| Decimal and conditional reductions | 2 | 0.295465 | 0.032820 | 0.262646 | 3.9% |
| Lookups and filters | 19 | 0.390426 | 0.158682 | 0.231744 | 3.4% |
| Sets | 2 | 0.140988 | 0.036130 | 0.104858 | 1.5% |
| Windows | 1 | 0.042559 | 0.004359 | 0.038200 | 0.6% |
| **All common answers** | 109 | 9.089264 | 2.293637 | 6.795627 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 51.83% | 0.004027 | 4.536708 | 0.018885 | 0.001792 | 4.561412 |
| Joins | 24 | 15.20% | 0.003345 | 1.330683 | 0.014300 | 0.001523 | 1.349851 |
| Grouping | 24 | 13.04% | 0.007592 | 1.141734 | 0.013624 | 0.045573 | 1.208523 |
| Wide scans | 4 | 6.87% | 0.005119 | 0.601507 | 0.004413 | 0.045713 | 0.656753 |
| Top-K | 9 | 6.37% | 0.001080 | 0.557737 | 0.006028 | 0.000708 | 0.565553 |
| Distinct | 5 | 1.94% | 0.000650 | 0.169616 | 0.002634 | 0.000300 | 0.173200 |
| Sets | 2 | 1.59% | 0.000267 | 0.139540 | 0.001071 | 0.000111 | 0.140988 |
| Filters | 10 | 1.53% | 0.001435 | 0.133709 | 0.005248 | 0.000628 | 0.141020 |
| Lookups | 9 | 1.14% | 0.014252 | 0.099489 | 0.008841 | 0.126824 | 0.249406 |
| Windows | 1 | 0.48% | 0.000154 | 0.041781 | 0.000568 | 0.000056 | 0.042559 |
| **All common answers** | 109 | 100.00% | 0.037921 | 8.752503 | 0.075612 | 0.223228 | 9.089264 |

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
| TPC-H (21) | 4.561412 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.039315 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.488537 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 4.561412 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.349851 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.208523 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.656753 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.565553 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.249406 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.173200 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.141020 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.140988 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.042559 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 4.561412 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.307193 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.093992 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.964247 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488537 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.359132 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.314751 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 9.773576 | 9.552010 | -0.221567 |
| Including session setup | 9.947878 | 9.725373 | -0.222505 |

**Retain** on the SQL-through-Arrow total.
