# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-parent-suffix-lookup/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 817.779 | 484.853 | 2.419× | 2.390× | 3.052× | 3.052× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 877.244 | 359.113 | 1.661× | 1.738× | 4.462× | 6.271× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 737.922 | 308.454 | 1.730× | 1.608× | 3.401× | 3.493× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 459.300 | 267.208 | 2.633× | 2.337× | 4.208× | 4.208× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 373.679 | 214.997 | 1.950× | 1.911× | 4.905× | 4.905× |
| Wide scans | 4 | 0 | 4 | 204.993 | 355.020 | 150.027 | 2.420× | 1.576× | 9.768× | 9.768× |
| Top-K | 9 | 2 | 7 | 263.112 | 325.369 | 107.059 | 1.519× | 1.496× | 3.650× | 3.650× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 125.455 | 92.636 | 3.822× | 3.822× | 3.831× | 3.831× |
| Sets | 2 | 0 | 2 | 36.130 | 51.996 | 15.866 | 1.428× | 1.431× | 1.520× | 1.520× |
| Windows | 1 | 0 | 1 | 4.359 | 12.585 | 8.226 | 2.887× | 2.887× | 2.887× | 2.887× |
| All common | 109 | 13 | 96 | 2293.637 | 4136.348 | 2008.437 | 1.903× | 1.943× | 4.208× | 9.768× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1379.082 | 828.442 | 2.703× | 2.390× | 4.208× | 6.271× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 854.222 | 360.239 | 1.665× | 1.911× | 3.650× | 4.571× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 577.864 | 257.791 | 1.759× | 1.679× | 3.493× | 3.493× |
| Projection & width | 12 | 2 | 10 | 395.566 | 522.023 | 171.259 | 1.487× | 1.439× | 9.768× | 9.768× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 263.336 | 163.324 | 2.567× | 2.887× | 4.905× | 4.905× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 214.864 | 124.466 | 2.386× | 2.531× | 3.830× | 3.830× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 324.957 | 102.916 | 1.181× | 1.296× | 2.392× | 2.392× |
| All common | 109 | 13 | 96 | 2293.637 | 4136.348 | 2008.437 | 1.903× | 1.943× | 4.208× | 9.768× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 10 | 70 | 1470.306 | 2432.309 | 1077.079 | 1.821× | 1.679× | 4.050× | 9.768× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1379.082 | 828.442 | 2.703× | 2.390× | 4.208× | 6.271× |
| Constrained | 8 | 3 | 5 | 272.691 | 324.957 | 102.916 | 1.181× | 1.296× | 2.392× | 2.392× |
| All common | 109 | 13 | 96 | 2293.637 | 4136.348 | 2008.437 | 1.903× | 1.943× | 4.208× | 9.768× |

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
| Later | 105 | 13 | 92 | 3811.602 | 3864.367 | 64.359 | 1.017× | 1.018× | 1.042× | 1.065× |
| First | 6 | 2 | 4 | 530.061 | 534.282 | 6.527 | 1.004× | 1.005× | 1.023× | 1.023× |
| All Parquet | 111 | 15 | 96 | 4341.663 | 4398.650 | 70.886 | 1.017× | 1.018× | 1.042× | 1.065× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 26 | 85 | 3787.801 | 3876.992 | 103.532 | 1.020× | 1.015× | 1.089× | 1.189× |
| Direct Vortex | 111 | 46 | 65 | 7437.812 | 7438.398 | 74.848 | 1.003× | 1.004× | 1.038× | 1.176× |
| Parquet | 111 | 15 | 96 | 4341.663 | 4398.650 | 70.886 | 1.017× | 1.018× | 1.042× | 1.065× |
| ORC | 111 | 34 | 77 | 5742.514 | 5788.534 | 67.409 | 1.011× | 1.009× | 1.052× | 1.152× |
| All inputs | 444 | 121 | 323 | 21309.789 | 21502.574 | 316.674 | 1.013× | 1.011× | 1.055× | 1.189× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 27 | 84 | 3400.636 | 3479.867 | 93.682 | 1.021× | 1.015× | 1.095× | 1.191× |
| Direct Vortex | 111 | 50 | 61 | 6920.638 | 6912.844 | 68.866 | 1.001× | 1.003× | 1.042× | 1.178× |
| Parquet | 111 | 15 | 96 | 3943.040 | 3998.038 | 67.075 | 1.017× | 1.018× | 1.042× | 1.074× |
| ORC | 111 | 37 | 73 | 5356.318 | 5395.747 | 61.359 | 1.011× | 1.009× | 1.051× | 1.151× |
| All inputs | 444 | 129 | 314 | 19620.632 | 19786.496 | 290.983 | 1.013× | 1.010× | 1.054× | 1.191× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1584.897 | 1606.460 | 30.511 | 1.016× | 1.019× | 1.041× | 1.062× |
| Joins | 24 | 4 | 20 | 797.415 | 809.494 | 13.933 | 1.016× | 1.017× | 1.042× | 1.065× |
| Grouping | 25 | 6 | 19 | 791.651 | 801.161 | 11.765 | 1.016× | 1.020× | 1.037× | 1.040× |
| Top-K | 9 | 0 | 9 | 321.553 | 325.369 | 3.816 | 1.015× | 1.012× | 1.038× | 1.038× |
| Wide scans | 4 | 1 | 3 | 352.007 | 355.020 | 3.114 | 1.013× | 1.009× | 1.035× | 1.035× |
| Filters | 10 | 0 | 10 | 134.854 | 137.916 | 3.062 | 1.022× | 1.024× | 1.045× | 1.045× |
| Lookups | 9 | 1 | 8 | 234.348 | 235.763 | 2.095 | 1.013× | 1.011× | 1.051× | 1.051× |
| Distinct | 5 | 1 | 4 | 61.380 | 62.886 | 1.565 | 1.025× | 1.025× | 1.046× | 1.046× |
| Sets | 2 | 0 | 2 | 51.092 | 51.996 | 0.904 | 1.017× | 1.017× | 1.024× | 1.024× |
| Windows | 1 | 0 | 1 | 12.466 | 12.585 | 0.119 | 1.010× | 1.010× | 1.010× | 1.010× |
| All Parquet | 111 | 15 | 96 | 4341.663 | 4398.650 | 70.886 | 1.017× | 1.018× | 1.042× | 1.065× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1506.967 | 1526.738 | 28.857 | 1.016× | 1.020× | 1.041× | 1.062× |
| Joins | 24 | 4 | 20 | 778.502 | 790.322 | 13.746 | 1.017× | 1.018× | 1.042× | 1.064× |
| Grouping | 25 | 6 | 19 | 720.451 | 731.117 | 11.466 | 1.017× | 1.021× | 1.040× | 1.041× |
| Top-K | 9 | 0 | 9 | 313.676 | 317.294 | 3.617 | 1.014× | 1.013× | 1.038× | 1.038× |
| Filters | 10 | 0 | 10 | 127.425 | 130.267 | 2.841 | 1.021× | 1.025× | 1.045× | 1.045× |
| Wide scans | 4 | 1 | 3 | 299.402 | 301.822 | 2.582 | 1.011× | 1.007× | 1.033× | 1.033× |
| Distinct | 5 | 1 | 4 | 57.969 | 59.395 | 1.500 | 1.025× | 1.026× | 1.048× | 1.048× |
| Lookups | 9 | 1 | 8 | 77.309 | 78.735 | 1.454 | 1.023× | 1.021× | 1.074× | 1.074× |
| Sets | 2 | 0 | 2 | 49.592 | 50.461 | 0.869 | 1.016× | 1.016× | 1.023× | 1.023× |
| Windows | 1 | 0 | 1 | 11.746 | 11.889 | 0.143 | 1.012× | 1.012× | 1.012× | 1.012× |
| All Parquet | 111 | 15 | 96 | 3943.040 | 3998.038 | 67.075 | 1.017× | 1.018× | 1.042× | 1.074× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 4.842 | +3.602 |
| tpch | 2048 | `q18` | 3.250 | +3.250 |
| tpch | 2048 | `q21` | 2.692 | +2.660 |
| uniform | 2048 | `inner_100000` | 2.578 | +2.511 |
| tpch | 2048 | `q19` | 2.391 | +2.353 |
| uniform | 256 | `wide_join_count` | 2.323 | +2.322 |
| tpch | 2048 | `q08` | 2.287 | +2.213 |
| tpch | 2048 | `q07` | 2.099 | +2.045 |

## Reproduce

From this directory, compare the two committed receipts without executing queries.

```sh
python3 ../compare_trials.py ../shared-sealed-dimension-matches .
```

With the original worker receipt directory, add `--workers PATH` to check
the input identities, output digests, native reservations and no-fallback fields.
The [resource receipt](paired_resources.json) preserves these checks.
Sampled resident memory covers supervised processes together. A native grant
bounds tracked state. Neither quantity establishes a process memory cap.
There is no new CPU study, rival pass or ClickBench ranking here.
