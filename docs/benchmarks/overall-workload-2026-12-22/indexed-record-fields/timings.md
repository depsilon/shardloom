## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015042 | 0.014655 | 0.014651 | 0.014891 |
| Context creation | 0.160492 | 0.155539 | 0.156155 | 0.158942 |
| Registration | 0.000905 | 0.000896 | 0.000893 | 0.000906 |
| Session setup | 0.176438 | 0.171090 | 0.171699 | 0.174739 |
| SQL declaration | 0.043336 | 0.044685 | 0.043180 | 0.043404 |
| Engine execution | 5.438853 | 9.551509 | 7.679433 | 5.027112 |
| Other work inside `collect()` | 0.084854 | 0.199261 | 0.074735 | 0.069729 |
| Public `collect()` | 5.523707 | 9.750770 | 7.754168 | 5.096841 |
| Arrow export | 0.278214 | 0.277382 | 0.275622 | 0.287968 |
| Execution through Arrow | 5.801921 | 10.028152 | 8.029790 | 5.384809 |
| **SQL through Arrow** | 5.845257 | 10.072838 | 8.072970 | 5.428214 |
| **With session setup** | 6.021696 | 10.243928 | 8.244670 | 5.602952 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077679 | 0.456419 | 0.323103 | 0.210290 |
| Filters | 10 | 0.138972 | 0.251329 | 0.173380 | 0.092326 |
| Grouping | 25 | 0.756884 | 1.452359 | 1.159174 | 0.769085 |
| Distinct | 5 | 0.056684 | 0.124068 | 0.061220 | 0.038374 |
| Top-K | 9 | 0.327535 | 1.030941 | 0.966852 | 0.444173 |
| Joins | 24 | 1.273747 | 2.476932 | 1.528364 | 1.186317 |
| Sets | 2 | 0.050500 | 0.078619 | 0.048853 | 0.029171 |
| Windows | 1 | 0.012662 | 0.068302 | 0.013737 | 0.015010 |
| Wide scans | 4 | 0.520074 | 0.000730 | 0.695922 | 0.344576 |
| TPC-H | 22 | 2.224117 | 3.611810 | 2.708828 | 1.897789 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.236159 | 0.629458 | 0.475829 | 0.375776 |
| Filters | 10 | 0.146494 | 0.266244 | 0.180134 | 0.098892 |
| Grouping | 25 | 0.827227 | 1.536483 | 1.226272 | 0.836136 |
| Distinct | 5 | 0.060184 | 0.131047 | 0.064256 | 0.041295 |
| Top-K | 9 | 0.335608 | 1.054539 | 0.973578 | 0.450312 |
| Joins | 24 | 1.292971 | 2.512478 | 1.545536 | 1.203114 |
| Sets | 2 | 0.052018 | 0.081462 | 0.050159 | 0.031040 |
| Windows | 1 | 0.013417 | 0.069683 | 0.014400 | 0.015693 |
| Wide scans | 4 | 0.576267 | 0.065804 | 0.751380 | 0.400033 |
| TPC-H | 22 | 2.304913 | 3.725639 | 2.791426 | 1.975923 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015042 | 0.014655 | 0.014651 | 0.014891 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160492 | 0.155539 | 0.156155 | 0.158942 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000905 | 0.000896 | 0.000893 | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.176438 | 0.171090 | 0.171699 | 0.174739 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038232 | 0.039895 | 0.038393 | 0.038233 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.055202 | 9.011887 | 7.210143 | 4.659745 | — | — | — |
| Other work inside `collect()` | 0.081652 | 0.194113 | 0.071805 | 0.066758 | — | — | — |
| Public `collect()` | 5.136853 | 9.206000 | 7.281948 | 4.726503 | 2.318495 | — | — |
| Arrow export | 0.230138 | 0.225363 | 0.224564 | 0.239552 | 0.214507 | — | — |
| Execution through Arrow | 5.366991 | 9.431363 | 7.506512 | 4.966056 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.405223 | 9.471258 | 7.544905 | 5.004289 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.581662 | 9.642348 | 7.716604 | 5.179028 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015042 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160492 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.176438 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038232 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.055202 | — | — | — |
| Other work inside `collect()` | 0.081652 | — | — | — |
| Public `collect()` | 5.136853 | 2.318495 | — | — |
| Arrow export | 0.230138 | 0.214507 | — | — |
| Execution through Arrow | 5.366991 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.405223 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.581662 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.355085 | 0.332927 | 1.022159 | 32.9% |
| Direct joins, outer joins and fanout | 22 | 0.981021 | 0.429731 | 0.551290 | 17.7% |
| Repeated inputs and subqueries | 9 | 0.580061 | 0.192092 | 0.387969 | 12.5% |
| Wide scans | 4 | 0.576267 | 0.204993 | 0.371274 | 11.9% |
| Grouping and DISTINCT | 30 | 0.922610 | 0.638792 | 0.283819 | 9.1% |
| Lookups and filters | 19 | 0.382653 | 0.158682 | 0.223971 | 7.2% |
| Decimal and conditional reductions | 2 | 0.206483 | 0.032820 | 0.173664 | 5.6% |
| Top-K | 9 | 0.335608 | 0.263112 | 0.072496 | 2.3% |
| Sets | 2 | 0.052018 | 0.036130 | 0.015888 | 0.5% |
| Windows | 1 | 0.013417 | 0.004359 | 0.009058 | 0.3% |
| **All common answers** | 109 | 5.405223 | 2.293637 | 3.111586 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.08% | 0.003973 | 1.874357 | 0.019307 | 0.001853 | 1.899490 |
| Joins | 24 | 25.20% | 0.003352 | 1.273747 | 0.014396 | 0.001476 | 1.292971 |
| Grouping | 24 | 14.30% | 0.007691 | 0.722992 | 0.014642 | 0.047291 | 0.792616 |
| Wide scans | 4 | 10.29% | 0.005034 | 0.520074 | 0.005500 | 0.045660 | 0.576267 |
| Top-K | 9 | 6.48% | 0.001129 | 0.327535 | 0.006202 | 0.000741 | 0.335608 |
| Filters | 10 | 2.75% | 0.001471 | 0.138972 | 0.005432 | 0.000619 | 0.146494 |
| Lookups | 9 | 1.54% | 0.014534 | 0.077679 | 0.011918 | 0.132027 | 0.236159 |
| Distinct | 5 | 1.12% | 0.000630 | 0.056684 | 0.002581 | 0.000289 | 0.060184 |
| Sets | 2 | 1.00% | 0.000270 | 0.050500 | 0.001123 | 0.000124 | 0.052018 |
| Windows | 1 | 0.25% | 0.000147 | 0.012662 | 0.000551 | 0.000057 | 0.013417 |
| **All common answers** | 109 | 100.00% | 0.038232 | 5.055202 | 0.081652 | 0.230138 | 5.405223 |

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
| Standard (80) | 3.164023 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.899490 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.341709 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.899490 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.292971 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.792616 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.576267 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.335608 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.236159 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.146494 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060184 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052018 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013417 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.899490 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.039909 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.892204 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.751661 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.341709 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262749 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217501 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.814554 | 5.845257 | 0.030703 |
| Including session setup | 5.989284 | 6.021696 | 0.032412 |

**Drop** on the SQL-through-Arrow total.
