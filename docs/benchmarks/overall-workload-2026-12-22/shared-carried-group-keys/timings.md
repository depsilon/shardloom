## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014361 | 0.014430 | 0.014474 | 0.014572 |
| Context creation | 0.153240 | 0.156190 | 0.156393 | 0.156312 |
| Registration | 0.000873 | 0.000898 | 0.000901 | 0.000882 |
| Session setup | 0.168475 | 0.171518 | 0.171768 | 0.171766 |
| SQL declaration | 0.042348 | 0.044579 | 0.042735 | 0.042654 |
| Engine execution | 4.199605 | 6.927321 | 5.617440 | 3.630572 |
| Other work inside `collect()` | 0.082346 | 0.204048 | 0.074325 | 0.068642 |
| Public `collect()` | 4.281951 | 7.131368 | 5.691765 | 3.699214 |
| Arrow export | 0.265040 | 0.267535 | 0.271661 | 0.282841 |
| Execution through Arrow | 4.546990 | 7.398904 | 5.963425 | 3.982055 |
| **SQL through Arrow** | 4.589339 | 7.443483 | 6.006161 | 4.024708 |
| **With session setup** | 4.757814 | 7.615002 | 6.177928 | 4.196474 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076811 | 0.488899 | 0.318313 | 0.194628 |
| Filters | 10 | 0.128082 | 0.268156 | 0.158462 | 0.083123 |
| Grouping | 25 | 0.719926 | 1.145420 | 1.015096 | 0.681027 |
| Distinct | 5 | 0.058019 | 0.087678 | 0.060082 | 0.038724 |
| Top-K | 9 | 0.310958 | 0.573642 | 0.802283 | 0.297970 |
| Joins | 24 | 0.920467 | 1.588410 | 1.108678 | 0.819852 |
| Sets | 2 | 0.049956 | 0.056486 | 0.048551 | 0.029421 |
| Windows | 1 | 0.011714 | 0.043321 | 0.013557 | 0.014359 |
| Wide scans | 4 | 0.296422 | 0.000711 | 0.000422 | 0.128559 |
| TPC-H | 22 | 1.627251 | 2.674598 | 2.091997 | 1.342909 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.227987 | 0.660333 | 0.473470 | 0.356946 |
| Filters | 10 | 0.135509 | 0.282997 | 0.165202 | 0.089609 |
| Grouping | 25 | 0.788930 | 1.230657 | 1.083662 | 0.751121 |
| Distinct | 5 | 0.061333 | 0.094664 | 0.063121 | 0.041614 |
| Top-K | 9 | 0.318834 | 0.598437 | 0.809014 | 0.304068 |
| Joins | 24 | 0.939380 | 1.623861 | 1.125864 | 0.836234 |
| Sets | 2 | 0.051447 | 0.059457 | 0.049931 | 0.031283 |
| Windows | 1 | 0.012457 | 0.044811 | 0.014218 | 0.014980 |
| Wide scans | 4 | 0.348869 | 0.066579 | 0.052414 | 0.179972 |
| TPC-H | 22 | 1.704593 | 2.781687 | 2.169264 | 1.418881 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014361 | 0.014430 | 0.014474 | 0.014572 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.153240 | 0.156190 | 0.156393 | 0.156312 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000873 | 0.000898 | 0.000901 | 0.000882 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.168475 | 0.171518 | 0.171768 | 0.171766 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037538 | 0.039678 | 0.038017 | 0.037823 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.996427 | 6.625814 | 5.345992 | 3.439874 | — | — | — |
| Other work inside `collect()` | 0.079299 | 0.198572 | 0.071423 | 0.065806 | — | — | — |
| Public `collect()` | 4.075726 | 6.824385 | 5.417415 | 3.505680 | 2.318495 | — | — |
| Arrow export | 0.219353 | 0.222430 | 0.225396 | 0.235838 | 0.214507 | — | — |
| Execution through Arrow | 4.295078 | 7.046816 | 5.642811 | 3.741518 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.332616 | 7.086494 | 5.680828 | 3.779341 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.501091 | 7.258013 | 5.852596 | 3.951107 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014361 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.153240 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000873 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.168475 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037538 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.996427 | — | — | — |
| Other work inside `collect()` | 0.079299 | — | — | — |
| Public `collect()` | 4.075726 | 2.318495 | — | — |
| Arrow export | 0.219353 | 0.214507 | — | — |
| Execution through Arrow | 4.295078 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.332616 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.501091 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.015384 | 0.332927 | 0.682457 | 33.5% |
| Direct joins, outer joins and fanout | 22 | 0.743389 | 0.429731 | 0.313658 | 15.4% |
| Repeated inputs and subqueries | 9 | 0.457116 | 0.192092 | 0.265024 | 13.0% |
| Grouping and DISTINCT | 30 | 0.863342 | 0.638792 | 0.224550 | 11.0% |
| Lookups and filters | 19 | 0.363497 | 0.158682 | 0.204814 | 10.0% |
| Wide scans | 4 | 0.348869 | 0.204993 | 0.143876 | 7.1% |
| Decimal and conditional reductions | 2 | 0.158283 | 0.032820 | 0.125463 | 6.2% |
| Top-K | 9 | 0.318834 | 0.263112 | 0.055722 | 2.7% |
| Sets | 2 | 0.051447 | 0.036130 | 0.015316 | 0.8% |
| Windows | 1 | 0.012457 | 0.004359 | 0.008098 | 0.4% |
| **All common answers** | 109 | 4.332616 | 2.293637 | 2.038979 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.48% | 0.003890 | 1.457876 | 0.018794 | 0.001830 | 1.482390 |
| Joins | 24 | 23.03% | 0.003339 | 0.920467 | 0.014033 | 0.001542 | 0.939380 |
| Grouping | 24 | 17.17% | 0.007662 | 0.686123 | 0.014246 | 0.046378 | 0.754410 |
| Top-K | 9 | 7.78% | 0.001094 | 0.310958 | 0.006043 | 0.000738 | 0.318834 |
| Wide scans | 4 | 7.42% | 0.004909 | 0.296422 | 0.005323 | 0.042215 | 0.348869 |
| Filters | 10 | 3.20% | 0.001460 | 0.128082 | 0.005385 | 0.000582 | 0.135509 |
| Lookups | 9 | 1.92% | 0.014200 | 0.076811 | 0.011377 | 0.125600 | 0.227987 |
| Distinct | 5 | 1.45% | 0.000568 | 0.058019 | 0.002456 | 0.000291 | 0.061333 |
| Sets | 2 | 1.25% | 0.000267 | 0.049956 | 0.001103 | 0.000121 | 0.051447 |
| Windows | 1 | 0.29% | 0.000148 | 0.011714 | 0.000539 | 0.000056 | 0.012457 |
| **All common answers** | 109 | 100.00% | 0.037538 | 3.996427 | 0.079299 | 0.219353 | 4.332616 |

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
| Standard (80) | 2.534424 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.482390 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.315802 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.482390 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.939380 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.754410 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.348869 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.318834 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.227987 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.135509 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061333 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051447 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012457 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.482390 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.835626 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.714777 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.513032 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.315802 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.259376 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.211612 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.609008 | 4.589339 | -0.019669 |
| Including session setup | 4.779004 | 4.757814 | -0.021191 |

**Retain** on the SQL-through-Arrow total.
