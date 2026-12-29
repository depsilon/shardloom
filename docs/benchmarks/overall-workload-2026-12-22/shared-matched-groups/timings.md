## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014799 | 0.014558 | 0.014552 | 0.014636 |
| Context creation | 0.158927 | 0.157040 | 0.156669 | 0.158233 |
| Registration | 0.000902 | 0.000898 | 0.000898 | 0.000900 |
| Session setup | 0.174628 | 0.172495 | 0.172119 | 0.173769 |
| SQL declaration | 0.043991 | 0.045198 | 0.043869 | 0.043566 |
| Engine execution | 5.310779 | 8.420678 | 7.488253 | 4.909426 |
| Other work inside `collect()` | 0.085754 | 0.205071 | 0.075773 | 0.070175 |
| Public `collect()` | 5.396533 | 8.625749 | 7.564025 | 4.979600 |
| Arrow export | 0.280674 | 0.271919 | 0.276527 | 0.285239 |
| Execution through Arrow | 5.677208 | 8.897668 | 7.840553 | 5.264839 |
| **SQL through Arrow** | 5.721199 | 8.942865 | 7.884422 | 5.308405 |
| **With session setup** | 5.895826 | 9.115361 | 8.056541 | 5.482174 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078037 | 0.477132 | 0.319698 | 0.204654 |
| Filters | 10 | 0.139429 | 0.276746 | 0.172377 | 0.092018 |
| Grouping | 25 | 0.765288 | 1.200572 | 1.174437 | 0.777990 |
| Distinct | 5 | 0.058852 | 0.088751 | 0.062047 | 0.039794 |
| Top-K | 9 | 0.331688 | 0.594736 | 0.955900 | 0.456737 |
| Joins | 24 | 1.227253 | 2.345642 | 1.463992 | 1.135734 |
| Sets | 2 | 0.050783 | 0.057079 | 0.048174 | 0.030147 |
| Windows | 1 | 0.011873 | 0.042804 | 0.013577 | 0.014442 |
| Wide scans | 4 | 0.510329 | 0.000716 | 0.689588 | 0.334670 |
| TPC-H | 22 | 2.137248 | 3.336499 | 2.588462 | 1.823238 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.238789 | 0.650528 | 0.474265 | 0.366288 |
| Filters | 10 | 0.147134 | 0.291445 | 0.179243 | 0.098677 |
| Grouping | 25 | 0.835840 | 1.286087 | 1.245634 | 0.848119 |
| Distinct | 5 | 0.062436 | 0.095767 | 0.065206 | 0.042802 |
| Top-K | 9 | 0.339838 | 0.619874 | 0.962720 | 0.462848 |
| Joins | 24 | 1.247038 | 2.381608 | 1.481798 | 1.152673 |
| Sets | 2 | 0.052362 | 0.060002 | 0.049574 | 0.032028 |
| Windows | 1 | 0.012626 | 0.044263 | 0.014276 | 0.015106 |
| Wide scans | 4 | 0.567125 | 0.067179 | 0.744071 | 0.389454 |
| TPC-H | 22 | 2.218011 | 3.446113 | 2.667634 | 1.900411 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014799 | 0.014558 | 0.014552 | 0.014636 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158927 | 0.157040 | 0.156669 | 0.158233 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000902 | 0.000898 | 0.000898 | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174628 | 0.172495 | 0.172119 | 0.173769 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039016 | 0.040326 | 0.039121 | 0.038698 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.923944 | 7.884104 | 7.018333 | 4.533969 | — | — | — |
| Other work inside `collect()` | 0.082625 | 0.199772 | 0.072833 | 0.067322 | — | — | — |
| Public `collect()` | 5.006568 | 8.083875 | 7.091166 | 4.601291 | 2.318495 | — | — |
| Arrow export | 0.232697 | 0.224055 | 0.228678 | 0.237658 | 0.214507 | — | — |
| Execution through Arrow | 5.239266 | 8.307930 | 7.319845 | 4.838949 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.278282 | 8.348257 | 7.358966 | 4.877647 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.452910 | 8.520752 | 7.531085 | 5.051416 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014799 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158927 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174628 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039016 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.923944 | — | — | — |
| Other work inside `collect()` | 0.082625 | — | — | — |
| Public `collect()` | 5.006568 | 2.318495 | — | — |
| Arrow export | 0.232697 | 0.214507 | — | — |
| Execution through Arrow | 5.239266 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.278282 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.452910 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.266508 | 0.332927 | 0.933581 | 31.3% |
| Direct joins, outer joins and fanout | 22 | 0.993680 | 0.429731 | 0.563949 | 18.9% |
| Wide scans | 4 | 0.567125 | 0.204993 | 0.362132 | 12.1% |
| Repeated inputs and subqueries | 9 | 0.531164 | 0.192092 | 0.339072 | 11.4% |
| Grouping and DISTINCT | 30 | 0.922082 | 0.638792 | 0.283291 | 9.5% |
| Lookups and filters | 19 | 0.385923 | 0.158682 | 0.227241 | 7.6% |
| Decimal and conditional reductions | 2 | 0.206975 | 0.032820 | 0.174155 | 5.8% |
| Top-K | 9 | 0.339838 | 0.263112 | 0.076726 | 2.6% |
| Sets | 2 | 0.052362 | 0.036130 | 0.016232 | 0.5% |
| Windows | 1 | 0.012626 | 0.004359 | 0.008267 | 0.3% |
| **All common answers** | 109 | 5.278282 | 2.293637 | 2.984645 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.24% | 0.004021 | 1.784594 | 0.019549 | 0.001885 | 1.810050 |
| Joins | 24 | 24.92% | 0.003484 | 1.227253 | 0.014736 | 0.001565 | 1.247038 |
| Grouping | 24 | 14.85% | 0.007735 | 0.731106 | 0.014810 | 0.047234 | 0.800885 |
| Wide scans | 4 | 10.36% | 0.005089 | 0.510329 | 0.005558 | 0.046150 | 0.567125 |
| Top-K | 9 | 6.74% | 0.001151 | 0.331688 | 0.006251 | 0.000748 | 0.339838 |
| Filters | 10 | 2.83% | 0.001516 | 0.139429 | 0.005550 | 0.000639 | 0.147134 |
| Lookups | 9 | 1.58% | 0.014941 | 0.078037 | 0.011842 | 0.133969 | 0.238789 |
| Distinct | 5 | 1.20% | 0.000638 | 0.058852 | 0.002619 | 0.000327 | 0.062436 |
| Sets | 2 | 1.03% | 0.000288 | 0.050783 | 0.001163 | 0.000127 | 0.052362 |
| Windows | 1 | 0.24% | 0.000154 | 0.011873 | 0.000547 | 0.000052 | 0.012626 |
| **All common answers** | 109 | 100.00% | 0.039016 | 4.923944 | 0.082625 | 0.232697 | 5.278282 |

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
| Standard (80) | 3.122693 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.810050 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.345539 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.810050 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.247038 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.800885 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.567125 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.339838 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.238789 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.147134 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062436 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052362 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012626 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.810050 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 0.990345 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.900831 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.743011 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.345539 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.267404 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.221101 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.694406 | 5.721199 | 0.026793 |
| Including session setup | 5.864044 | 5.895826 | 0.031782 |

**Drop** on the SQL-through-Arrow total.
