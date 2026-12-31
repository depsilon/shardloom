# Where the retained changes helped and where time remains

[Control](../shared-bounded-ordered-index/README.md) · [Current](../shared-shared-packed-rank/README.md) ·
[Every paired call, largest workflow regression first](pairs.csv)

One observation per request and build. Each table partitions its own population.
A ratio below one means the current build was faster. Positive ms adds only
the slower results, before subtracting any wins. Geo is the geometric mean
of individual ratios. The median and nearest-rank p95 describe the spread
across queries. They do not estimate run-to-run variation.

## Remaining Parquet SQL through Arrow gaps

The base is the fastest eligible saved local rival for each common request.
The 256 MiB requests exclude uncapped Polars. The monthly cast and TPC-H Q01
differ in semantics across engines and are excluded only from this comparison.
The first table assigns each request to one investigation. These differences
include the full call and cannot identify time spent inside any one operator.

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 860.587 | 527.661 | 2.542× | 2.392× | 3.491× | 3.491× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 871.540 | 353.234 | 1.651× | 1.745× | 4.309× | 6.315× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 736.134 | 306.589 | 1.721× | 1.600× | 3.373× | 3.459× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 459.847 | 267.755 | 2.636× | 2.358× | 4.233× | 4.233× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 372.762 | 214.080 | 1.947× | 1.900× | 5.057× | 5.057× |
| Wide scans | 4 | 0 | 4 | 204.993 | 353.167 | 148.174 | 2.406× | 1.557× | 9.788× | 9.788× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 158.988 | 126.169 | 4.770× | 4.882× | 5.918× | 5.918× |
| Top-K | 9 | 2 | 7 | 263.112 | 323.008 | 104.806 | 1.507× | 1.446× | 3.599× | 3.599× |
| Sets | 2 | 0 | 2 | 36.130 | 51.682 | 15.552 | 1.417× | 1.421× | 1.526× | 1.526× |
| Windows | 1 | 0 | 1 | 4.359 | 12.689 | 8.330 | 2.911× | 2.911× | 2.911× | 2.911× |
| All common | 109 | 13 | 96 | 2293.637 | 4200.404 | 2072.348 | 1.913× | 1.967× | 4.309× | 9.788× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1419.654 | 869.014 | 2.769× | 2.392× | 5.918× | 6.315× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 849.064 | 355.080 | 1.655× | 1.900× | 3.599× | 4.548× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 610.901 | 290.752 | 1.807× | 1.651× | 3.491× | 3.491× |
| Projection & width | 12 | 2 | 10 | 395.566 | 519.919 | 169.263 | 1.484× | 1.445× | 9.788× | 9.788× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 259.899 | 159.887 | 2.540× | 2.911× | 5.057× | 5.057× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 211.973 | 121.575 | 2.354× | 2.491× | 3.783× | 3.783× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 328.994 | 106.778 | 1.191× | 1.295× | 2.405× | 2.405× |
| All common | 109 | 13 | 96 | 2293.637 | 4200.404 | 2072.348 | 1.913× | 1.967× | 4.309× | 9.788× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 10 | 70 | 1470.306 | 2451.756 | 1096.556 | 1.821× | 1.654× | 3.947× | 9.788× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1419.654 | 869.014 | 2.769× | 2.392× | 5.918× | 6.315× |
| Constrained | 8 | 3 | 5 | 272.691 | 328.994 | 106.778 | 1.191× | 1.295× | 2.405× | 2.405× |
| All common | 109 | 13 | 96 | 2293.637 | 4200.404 | 2072.348 | 1.913× | 1.967× | 4.309× | 9.788× |

## Paired ShardLoom observations

These tables use the integrated control on identical inputs. The monthly cast
uses the verified truncating result on both builds. Session setup is separate.
Only the full Parquet workflow determines the speed decision for each trial.
This comparison spans multiple changes and does not revise those decisions.

### First and later Parquet calls in the six sessions

First calls include one-time work such as loading Arrow. Each session starts
with a different query or dataset, so their totals cannot isolate that cost.
The paired file preserves declaration, collect, export and engine separately.
Engine is inside collect. The other three clocks sum to SQL through Arrow.

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Later | 105 | 55 | 50 | 3948.959 | 3928.190 | 21.004 | 0.994× | 0.999× | 1.026× | 1.040× |
| First | 6 | 5 | 1 | 534.187 | 533.169 | 0.421 | 0.998× | 0.998× | 1.006× | 1.006× |
| All Parquet | 111 | 60 | 51 | 4483.146 | 4461.359 | 21.425 | 0.994× | 0.998× | 1.026× | 1.040× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 49 | 62 | 3903.620 | 3891.741 | 39.010 | 1.002× | 1.008× | 1.059× | 1.080× |
| ORC | 111 | 54 | 57 | 5925.806 | 5902.878 | 34.815 | 0.998× | 1.000× | 1.031× | 1.085× |
| Direct Vortex | 111 | 67 | 44 | 7525.951 | 7469.288 | 33.170 | 0.995× | 0.997× | 1.026× | 1.049× |
| Parquet | 111 | 60 | 51 | 4483.146 | 4461.359 | 21.425 | 0.994× | 0.998× | 1.026× | 1.040× |
| All inputs | 444 | 230 | 214 | 21838.523 | 21725.266 | 128.419 | 0.997× | 0.999× | 1.036× | 1.085× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 49 | 62 | 3512.300 | 3500.695 | 38.405 | 1.002× | 1.008× | 1.064× | 1.088× |
| Direct Vortex | 111 | 66 | 45 | 7007.396 | 6948.437 | 29.519 | 0.994× | 0.997× | 1.025× | 1.049× |
| ORC | 111 | 57 | 54 | 5538.974 | 5510.959 | 28.597 | 0.997× | 0.999× | 1.025× | 1.076× |
| Parquet | 111 | 58 | 53 | 4082.475 | 4062.068 | 21.857 | 0.995× | 0.999× | 1.028× | 1.049× |
| All inputs | 444 | 230 | 214 | 20141.145 | 20022.159 | 118.378 | 0.997× | 0.999× | 1.036× | 1.088× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 7 | 15 | 1655.271 | 1646.217 | 8.846 | 0.998× | 1.004× | 1.020× | 1.031× |
| Joins | 24 | 16 | 8 | 848.857 | 844.357 | 4.187 | 0.988× | 0.994× | 1.026× | 1.035× |
| Grouping | 25 | 18 | 7 | 803.524 | 795.164 | 2.543 | 0.989× | 0.992× | 1.020× | 1.026× |
| Top-K | 9 | 4 | 5 | 322.481 | 323.008 | 2.349 | 1.001× | 1.002× | 1.040× | 1.040× |
| Lookups | 9 | 3 | 6 | 233.749 | 234.070 | 1.353 | 1.005× | 1.002× | 1.037× | 1.037× |
| Filters | 10 | 5 | 5 | 138.180 | 138.692 | 1.184 | 0.998× | 1.000× | 1.023× | 1.023× |
| Distinct | 5 | 2 | 3 | 62.166 | 62.313 | 0.656 | 1.002× | 1.006× | 1.026× | 1.026× |
| Wide scans | 4 | 3 | 1 | 353.914 | 353.167 | 0.276 | 0.996× | 0.996× | 1.002× | 1.002× |
| Sets | 2 | 1 | 1 | 52.290 | 51.682 | 0.030 | 0.986× | 0.986× | 1.001× | 1.001× |
| Windows | 1 | 1 | 0 | 12.714 | 12.689 | 0.000 | 0.998× | 0.998× | 0.998× | 0.998× |
| All Parquet | 111 | 60 | 51 | 4483.146 | 4461.359 | 21.425 | 0.994× | 0.998× | 1.026× | 1.040× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 7 | 15 | 1575.945 | 1566.912 | 8.783 | 0.997× | 1.003× | 1.022× | 1.031× |
| Joins | 24 | 16 | 8 | 829.455 | 825.041 | 4.252 | 0.987× | 0.994× | 1.026× | 1.036× |
| Grouping | 25 | 16 | 9 | 733.260 | 725.462 | 2.866 | 0.990× | 0.991× | 1.020× | 1.027× |
| Top-K | 9 | 4 | 5 | 314.368 | 315.001 | 2.459 | 1.001× | 1.002× | 1.043× | 1.043× |
| Lookups | 9 | 3 | 6 | 77.380 | 78.209 | 1.337 | 1.012× | 1.008× | 1.049× | 1.049× |
| Filters | 10 | 5 | 5 | 130.411 | 131.045 | 1.217 | 0.999× | 0.999× | 1.027× | 1.027× |
| Distinct | 5 | 2 | 3 | 58.622 | 58.799 | 0.724 | 1.002× | 1.013× | 1.028× | 1.028× |
| Wide scans | 4 | 3 | 1 | 300.271 | 299.492 | 0.215 | 0.992× | 0.994× | 1.001× | 1.001× |
| Sets | 2 | 1 | 1 | 50.799 | 50.159 | 0.005 | 0.985× | 0.985× | 1.000× | 1.000× |
| Windows | 1 | 1 | 0 | 11.963 | 11.949 | 0.000 | 0.999× | 0.999× | 0.999× | 0.999× |
| All Parquet | 111 | 58 | 53 | 4082.475 | 4062.068 | 21.857 | 0.995× | 0.999× | 1.028× | 1.049× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q14` | 2.201 | +2.184 |
| uniform | 256 | `wide_join_count` | 1.806 | +1.777 |
| uniform | 256 | `filtered_top` | 1.161 | +1.216 |
| tpch | 2048 | `q06` | 0.961 | +0.921 |
| tpch | 2048 | `q16` | 0.891 | +0.871 |
| tpch | 2048 | `q18` | 0.844 | +0.819 |
| uniform | 256 | `text_int` | 0.828 | +0.822 |
| skew | 2048 | `filtered_top` | 0.784 | +0.811 |

## Reproduce

From this directory, compare the two committed receipts without executing queries.

```sh
python3 ../compare_trials.py ../shared-bounded-ordered-index .
```

With the original worker receipt directory, add `--workers PATH` to check
the input identities, output digests, native reservations and no-fallback fields.
The [resource receipt](paired_resources.json) preserves these checks.
Sampled resident memory covers supervised processes together. A native grant
bounds tracked state. Neither quantity establishes a process memory cap.
There is no new CPU study, rival pass or ClickBench ranking here.
