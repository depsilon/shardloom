## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014568 | 0.014595 | 0.014677 | 0.014489 |
| Context creation | 0.159178 | 0.157030 | 0.156559 | 0.158208 |
| Registration | 0.000905 | 0.000895 | 0.000889 | 0.000904 |
| Session setup | 0.174651 | 0.172520 | 0.172126 | 0.173601 |
| SQL declaration | 0.043317 | 0.044143 | 0.042785 | 0.042852 |
| Engine execution | 5.782118 | 10.321911 | 8.098450 | 5.437043 |
| Other work inside `collect()` | 0.078764 | 0.194872 | 0.070399 | 0.064120 |
| Public `collect()` | 5.860881 | 10.516783 | 8.168848 | 5.501163 |
| Arrow export | 0.279956 | 0.276857 | 0.276844 | 0.284290 |
| Execution through Arrow | 6.140838 | 10.793640 | 8.445692 | 5.785453 |
| **SQL through Arrow** | 6.184155 | 10.837783 | 8.488477 | 5.828305 |
| **With session setup** | 6.358805 | 11.010303 | 8.660603 | 6.001906 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079109 | 0.445622 | 0.321096 | 0.209250 |
| Filters | 10 | 0.141015 | 0.239875 | 0.173990 | 0.086616 |
| Grouping | 25 | 0.885297 | 1.647435 | 1.297174 | 0.915985 |
| Distinct | 5 | 0.114302 | 0.123624 | 0.124498 | 0.096590 |
| Top-K | 9 | 0.341581 | 1.087994 | 1.064876 | 0.538465 |
| Joins | 24 | 1.263607 | 3.145577 | 1.520848 | 1.184141 |
| Sets | 2 | 0.049691 | 0.074671 | 0.051096 | 0.029635 |
| Windows | 1 | 0.011898 | 0.068469 | 0.013644 | 0.013889 |
| Wide scans | 4 | 0.597143 | 0.000739 | 0.771639 | 0.432523 |
| TPC-H | 22 | 2.298475 | 3.487905 | 2.759588 | 1.929948 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235418 | 0.616012 | 0.472857 | 0.367735 |
| Filters | 10 | 0.148648 | 0.255007 | 0.181018 | 0.093249 |
| Grouping | 25 | 0.955450 | 1.729831 | 1.365203 | 0.982738 |
| Distinct | 5 | 0.117808 | 0.130777 | 0.127694 | 0.099609 |
| Top-K | 9 | 0.349699 | 1.111576 | 1.071820 | 0.544550 |
| Joins | 24 | 1.282848 | 3.181930 | 1.538683 | 1.200902 |
| Sets | 2 | 0.051243 | 0.077519 | 0.052545 | 0.031529 |
| Windows | 1 | 0.012646 | 0.069882 | 0.014346 | 0.014548 |
| Wide scans | 4 | 0.652888 | 0.067901 | 0.825864 | 0.486489 |
| TPC-H | 22 | 2.377507 | 3.597347 | 2.838447 | 2.006955 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014568 | 0.014595 | 0.014677 | 0.014489 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159178 | 0.157030 | 0.156559 | 0.158208 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000905 | 0.000895 | 0.000889 | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174651 | 0.172520 | 0.172126 | 0.173601 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038483 | 0.039504 | 0.037963 | 0.038089 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.399536 | 9.818476 | 7.635421 | 5.060018 | — | — | — |
| Other work inside `collect()` | 0.076666 | 0.190539 | 0.068427 | 0.062249 | — | — | — |
| Public `collect()` | 5.476202 | 10.009015 | 7.703848 | 5.122267 | 2.318495 | — | — |
| Arrow export | 0.232181 | 0.227680 | 0.228524 | 0.235840 | 0.214507 | — | — |
| Execution through Arrow | 5.708382 | 10.236695 | 7.932372 | 5.358107 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.746865 | 10.276199 | 7.970336 | 5.396196 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.921516 | 10.448720 | 8.142461 | 5.569797 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014568 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159178 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174651 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038483 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.399536 | — | — | — |
| Other work inside `collect()` | 0.076666 | — | — | — |
| Public `collect()` | 5.476202 | 2.318495 | — | — |
| Arrow export | 0.232181 | 0.214507 | — | — |
| Execution through Arrow | 5.708382 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.746865 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.921516 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.365097 | 0.332927 | 1.032170 | 29.9% |
| Direct joins, outer joins and fanout | 22 | 0.983393 | 0.429731 | 0.553662 | 16.0% |
| Grouping and DISTINCT | 30 | 1.112349 | 0.638792 | 0.473557 | 13.7% |
| Wide scans | 4 | 0.652888 | 0.204993 | 0.447895 | 13.0% |
| Repeated inputs and subqueries | 9 | 0.625151 | 0.192092 | 0.433059 | 12.5% |
| Lookups and filters | 19 | 0.384066 | 0.158682 | 0.225384 | 6.5% |
| Decimal and conditional reductions | 2 | 0.210334 | 0.032820 | 0.177515 | 5.1% |
| Top-K | 9 | 0.349699 | 0.263112 | 0.086587 | 2.5% |
| Sets | 2 | 0.051243 | 0.036130 | 0.015112 | 0.4% |
| Windows | 1 | 0.012646 | 0.004359 | 0.008287 | 0.2% |
| **All common answers** | 109 | 5.746865 | 2.293637 | 3.453228 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.09% | 0.003982 | 1.948955 | 0.019255 | 0.001821 | 1.974013 |
| Joins | 24 | 23.40% | 0.003375 | 1.263607 | 0.014302 | 0.001564 | 1.282848 |
| Grouping | 24 | 15.78% | 0.007929 | 0.852235 | 0.013723 | 0.047767 | 0.921654 |
| Wide scans | 4 | 11.06% | 0.005000 | 0.597143 | 0.004520 | 0.046224 | 0.652888 |
| Top-K | 9 | 6.33% | 0.001153 | 0.341581 | 0.006213 | 0.000752 | 0.349699 |
| Filters | 10 | 2.61% | 0.001507 | 0.141015 | 0.005485 | 0.000642 | 0.148648 |
| Distinct | 5 | 2.12% | 0.000614 | 0.114302 | 0.002571 | 0.000320 | 0.117808 |
| Lookups | 9 | 1.47% | 0.014477 | 0.079109 | 0.008919 | 0.132912 | 0.235418 |
| Sets | 2 | 0.92% | 0.000292 | 0.049691 | 0.001137 | 0.000122 | 0.051243 |
| Windows | 1 | 0.22% | 0.000152 | 0.011898 | 0.000540 | 0.000056 | 0.012646 |
| **All common answers** | 109 | 100.00% | 0.038483 | 5.399536 | 0.076666 | 0.232181 | 5.746865 |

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
| Standard (80) | 3.386877 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.974013 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.385975 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.974013 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.282848 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.921654 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.652888 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.349699 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235418 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148648 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.117808 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051243 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012646 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.974013 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.028181 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.005972 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.828708 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.385975 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.281871 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.242145 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.155729 | 6.184155 | 0.028425 |
| Including session setup | 6.328314 | 6.358805 | 0.030491 |

**Drop** on the SQL-through-Arrow total.
