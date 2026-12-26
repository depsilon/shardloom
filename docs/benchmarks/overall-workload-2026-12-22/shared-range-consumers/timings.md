## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014890 | 0.014794 | 0.014868 | 0.014930 |
| Context creation | 0.158007 | 0.156567 | 0.157259 | 0.160128 |
| Registration | 0.000905 | 0.000932 | 0.000902 | 0.000916 |
| Session setup | 0.173801 | 0.172293 | 0.173029 | 0.175974 |
| SQL declaration | 0.042545 | 0.044056 | 0.041927 | 0.042539 |
| Engine execution | 9.794705 | 18.014907 | 13.960012 | 9.199015 |
| Other work inside `collect()` | 0.077697 | 0.192580 | 0.067125 | 0.061660 |
| Public `collect()` | 9.872403 | 18.207487 | 14.027137 | 9.260675 |
| Arrow export | 0.268874 | 0.269547 | 0.268433 | 0.268869 |
| Execution through Arrow | 10.141277 | 18.477034 | 14.295569 | 9.529544 |
| **SQL through Arrow** | 10.183822 | 18.521090 | 14.337496 | 9.572083 |
| **With session setup** | 10.357624 | 18.693383 | 14.510526 | 9.748056 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097914 | 0.554556 | 0.653365 | 0.248722 |
| Filters | 10 | 0.135830 | 0.240893 | 0.189771 | 0.088918 |
| Grouping | 25 | 1.175478 | 1.971830 | 1.636337 | 1.144879 |
| Distinct | 5 | 0.168211 | 0.185152 | 0.207313 | 0.154760 |
| Top-K | 9 | 0.558377 | 1.386960 | 1.793518 | 0.789310 |
| Joins | 24 | 1.327068 | 3.300347 | 1.830802 | 1.267040 |
| Sets | 2 | 0.144921 | 0.155517 | 0.138011 | 0.090213 |
| Windows | 1 | 0.042362 | 0.095659 | 0.041061 | 0.044219 |
| Wide scans | 4 | 0.596765 | 0.001056 | 0.769056 | 0.441369 |
| TPC-H | 22 | 5.547778 | 10.122938 | 6.700779 | 4.929584 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.247357 | 0.719927 | 0.801724 | 0.397120 |
| Filters | 10 | 0.143231 | 0.255520 | 0.196377 | 0.095218 |
| Grouping | 25 | 1.242555 | 2.054785 | 1.700163 | 1.208083 |
| Distinct | 5 | 0.171845 | 0.192531 | 0.210408 | 0.157850 |
| Top-K | 9 | 0.566259 | 1.410376 | 1.800120 | 0.795083 |
| Joins | 24 | 1.345960 | 3.335675 | 1.847497 | 1.283407 |
| Sets | 2 | 0.146393 | 0.158302 | 0.139318 | 0.091445 |
| Windows | 1 | 0.043102 | 0.097078 | 0.041686 | 0.044863 |
| Wide scans | 4 | 0.650550 | 0.065591 | 0.822567 | 0.494398 |
| TPC-H | 22 | 5.626572 | 10.231307 | 6.777637 | 5.004615 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014890 | 0.014794 | 0.014868 | 0.014930 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158007 | 0.156567 | 0.157259 | 0.160128 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000905 | 0.000932 | 0.000902 | 0.000916 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173801 | 0.172293 | 0.173029 | 0.175974 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037730 | 0.039374 | 0.037173 | 0.037473 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.275273 | 17.383142 | 13.355671 | 8.680537 | — | — | — |
| Other work inside `collect()` | 0.075590 | 0.188328 | 0.065198 | 0.059765 | — | — | — |
| Public `collect()` | 9.350863 | 17.571470 | 13.420869 | 8.740302 | 2.318495 | — | — |
| Arrow export | 0.220865 | 0.221692 | 0.221257 | 0.221984 | 0.214507 | — | — |
| Execution through Arrow | 9.571728 | 17.793161 | 13.642126 | 8.962286 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.609458 | 17.832536 | 13.679299 | 8.999759 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.783259 | 18.004829 | 13.852328 | 9.175732 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014890 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158007 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173801 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037730 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.275273 | — | — | — |
| Other work inside `collect()` | 0.075590 | — | — | — |
| Public `collect()` | 9.350863 | 2.318495 | — | — |
| Arrow export | 0.220865 | 0.214507 | — | — |
| Execution through Arrow | 9.571728 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.609458 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.783259 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.541682 | 0.332927 | 2.208755 | 30.2% |
| Repeated inputs and subqueries | 9 | 2.198543 | 0.192092 | 2.006451 | 27.4% |
| Direct joins, outer joins and fanout | 22 | 1.309032 | 0.429731 | 0.879301 | 12.0% |
| Grouping and DISTINCT | 30 | 1.464331 | 0.638792 | 0.825540 | 11.3% |
| Wide scans | 4 | 0.650550 | 0.204993 | 0.445557 | 6.1% |
| Top-K | 9 | 0.566259 | 0.263112 | 0.303147 | 4.1% |
| Decimal and conditional reductions | 2 | 0.298979 | 0.032820 | 0.266159 | 3.6% |
| Lookups and filters | 19 | 0.390588 | 0.158682 | 0.231906 | 3.2% |
| Sets | 2 | 0.146393 | 0.036130 | 0.110262 | 1.5% |
| Windows | 1 | 0.043102 | 0.004359 | 0.038742 | 0.5% |
| **All common answers** | 109 | 9.609458 | 2.293637 | 7.315821 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 54.57% | 0.003894 | 5.061759 | 0.018938 | 0.001761 | 5.086352 |
| Joins | 24 | 14.31% | 0.003276 | 1.327068 | 0.014120 | 0.001495 | 1.345960 |
| Grouping | 24 | 12.31% | 0.007675 | 1.142065 | 0.013568 | 0.045103 | 1.208411 |
| Wide scans | 4 | 6.43% | 0.004890 | 0.596765 | 0.004480 | 0.044415 | 0.650550 |
| Top-K | 9 | 6.02% | 0.001106 | 0.558377 | 0.006056 | 0.000720 | 0.566259 |
| Distinct | 5 | 1.81% | 0.000650 | 0.168211 | 0.002672 | 0.000312 | 0.171845 |
| Sets | 2 | 1.56% | 0.000279 | 0.144921 | 0.001073 | 0.000119 | 0.146393 |
| Filters | 10 | 1.46% | 0.001464 | 0.135830 | 0.005322 | 0.000615 | 0.143231 |
| Lookups | 9 | 1.06% | 0.014356 | 0.097914 | 0.008818 | 0.126268 | 0.247357 |
| Windows | 1 | 0.46% | 0.000141 | 0.042362 | 0.000541 | 0.000058 | 0.043102 |
| **All common answers** | 109 | 100.00% | 0.037730 | 9.275273 | 0.075590 | 0.220865 | 9.609458 |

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
| TPC-H (21) | 5.086352 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.034459 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.488647 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.086352 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.345960 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.208411 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.650550 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566259 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.247357 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.171845 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.146393 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.143231 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.043102 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.086352 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.307740 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.089576 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.958261 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488647 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.359174 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.319708 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 10.262310 | 10.183822 | -0.078487 |
| Including session setup | 10.435277 | 10.357624 | -0.077653 |

**Retain** on the SQL-through-Arrow total.
