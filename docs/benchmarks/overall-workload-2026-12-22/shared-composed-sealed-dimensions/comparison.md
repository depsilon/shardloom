# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-composed-sealed-dimensions/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 871.099 | 538.173 | 2.568× | 2.562× | 3.241× | 3.241× |
| Grouping and DISTINCT | 30 | 8 | 22 | 638.792 | 918.696 | 395.952 | 1.719× | 1.726× | 4.744× | 6.523× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 776.179 | 346.448 | 1.847× | 1.733× | 3.523× | 3.693× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 499.488 | 307.396 | 2.888× | 2.629× | 5.014× | 5.014× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 428.557 | 269.875 | 2.234× | 1.979× | 5.789× | 5.789× |
| Wide scans | 4 | 0 | 4 | 204.993 | 396.444 | 191.451 | 2.788× | 1.766× | 12.234× | 12.234× |
| Top-K | 9 | 2 | 7 | 263.112 | 339.251 | 120.645 | 1.613× | 1.572× | 4.419× | 4.419× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 131.889 | 99.069 | 4.021× | 4.025× | 4.195× | 4.195× |
| Sets | 2 | 0 | 2 | 36.130 | 52.094 | 15.963 | 1.433× | 1.435× | 1.506× | 1.506× |
| Windows | 1 | 0 | 1 | 4.359 | 12.662 | 8.303 | 2.905× | 2.905× | 2.905× | 2.905× |
| All common | 109 | 10 | 99 | 2293.637 | 4426.358 | 2293.275 | 2.044× | 1.979× | 4.744× | 12.234× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1483.353 | 932.713 | 2.926× | 2.761× | 5.014× | 6.523× |
| Distribution sensitivity | 33 | 5 | 28 | 563.995 | 926.573 | 431.458 | 1.833× | 1.928× | 4.419× | 5.789× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 605.968 | 285.632 | 1.878× | 1.758× | 3.693× | 3.693× |
| Projection & width | 12 | 2 | 10 | 395.566 | 572.488 | 221.428 | 1.610× | 1.548× | 12.234× | 12.234× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 268.534 | 168.522 | 2.625× | 2.905× | 4.830× | 4.830× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 352.561 | 127.039 | 1.265× | 1.447× | 2.981× | 2.981× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 216.881 | 126.484 | 2.424× | 2.599× | 3.727× | 3.727× |
| All common | 109 | 10 | 99 | 2293.637 | 4426.358 | 2293.275 | 2.044× | 1.979× | 4.744× | 12.234× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 7 | 73 | 1470.306 | 2590.444 | 1233.524 | 1.952× | 1.858× | 4.464× | 12.234× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1483.353 | 932.713 | 2.926× | 2.761× | 5.014× | 6.523× |
| Constrained | 8 | 3 | 5 | 272.691 | 352.561 | 127.039 | 1.265× | 1.447× | 2.981× | 2.981× |
| All common | 109 | 10 | 99 | 2293.637 | 4426.358 | 2293.275 | 2.044× | 1.979× | 4.744× | 12.234× |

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
| Later | 105 | 6 | 99 | 3811.602 | 4076.565 | 267.016 | 1.084× | 1.053× | 1.257× | 3.201× |
| First | 6 | 0 | 6 | 530.061 | 632.159 | 102.098 | 1.229× | 1.247× | 1.295× | 1.295× |
| All Parquet | 111 | 6 | 105 | 4341.663 | 4708.725 | 369.114 | 1.091× | 1.055× | 1.262× | 3.201× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 19 | 92 | 3787.801 | 4734.400 | 953.058 | 1.183× | 1.104× | 1.829× | 3.366× |
| Direct Vortex | 111 | 23 | 88 | 7437.812 | 8099.503 | 685.017 | 1.072× | 1.027× | 1.337× | 1.866× |
| Parquet | 111 | 6 | 105 | 4341.663 | 4708.725 | 369.114 | 1.091× | 1.055× | 1.262× | 3.201× |
| ORC | 111 | 22 | 89 | 5742.514 | 6064.389 | 338.890 | 1.060× | 1.032× | 1.189× | 2.877× |
| All inputs | 444 | 70 | 374 | 21309.789 | 23607.016 | 2346.079 | 1.100× | 1.039× | 1.405× | 3.366× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 20 | 91 | 3400.636 | 4191.436 | 799.357 | 1.198× | 1.047× | 2.799× | 4.669× |
| Direct Vortex | 111 | 29 | 82 | 6920.638 | 7424.378 | 530.760 | 1.068× | 1.022× | 1.405× | 2.003× |
| Parquet | 111 | 11 | 100 | 3943.040 | 4156.943 | 219.705 | 1.081× | 1.030× | 1.269× | 5.234× |
| ORC | 111 | 31 | 80 | 5356.318 | 5522.530 | 189.249 | 1.041× | 1.015× | 1.131× | 4.209× |
| All inputs | 444 | 91 | 353 | 19620.632 | 21295.286 | 1739.070 | 1.096× | 1.026× | 1.445× | 5.234× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1584.897 | 1730.875 | 146.766 | 1.100× | 1.102× | 1.212× | 1.257× |
| Grouping | 25 | 1 | 24 | 791.651 | 841.384 | 49.987 | 1.059× | 1.026× | 1.219× | 1.236× |
| Joins | 24 | 1 | 23 | 797.415 | 845.350 | 48.415 | 1.078× | 1.049× | 1.313× | 1.324× |
| Lookups | 9 | 0 | 9 | 234.348 | 282.058 | 47.710 | 1.113× | 1.055× | 1.295× | 1.295× |
| Wide scans | 4 | 0 | 4 | 352.007 | 396.444 | 44.437 | 1.167× | 1.177× | 1.262× | 1.262× |
| Top-K | 9 | 0 | 9 | 321.553 | 339.251 | 17.698 | 1.078× | 1.059× | 1.257× | 1.257× |
| Filters | 10 | 1 | 9 | 134.854 | 146.499 | 11.894 | 1.216× | 1.037× | 3.201× | 3.201× |
| Distinct | 5 | 1 | 4 | 61.380 | 62.109 | 1.008 | 1.012× | 1.010× | 1.041× | 1.041× |
| Sets | 2 | 0 | 2 | 51.092 | 52.094 | 1.002 | 1.021× | 1.021× | 1.027× | 1.027× |
| Windows | 1 | 0 | 1 | 12.466 | 12.662 | 0.196 | 1.016× | 1.016× | 1.016× | 1.016× |
| All Parquet | 111 | 6 | 105 | 4341.663 | 4708.725 | 369.114 | 1.091× | 1.055× | 1.262× | 3.201× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1506.967 | 1600.264 | 96.665 | 1.068× | 1.069× | 1.114× | 1.187× |
| Grouping | 25 | 1 | 24 | 720.451 | 757.179 | 36.984 | 1.059× | 1.027× | 1.232× | 1.243× |
| Wide scans | 4 | 0 | 4 | 299.402 | 329.895 | 30.492 | 1.142× | 1.151× | 1.210× | 1.210× |
| Top-K | 9 | 0 | 9 | 313.676 | 331.062 | 17.386 | 1.079× | 1.059× | 1.269× | 1.269× |
| Joins | 24 | 5 | 19 | 778.502 | 790.022 | 13.122 | 1.019× | 1.017× | 1.038× | 1.141× |
| Filters | 10 | 2 | 8 | 127.425 | 138.698 | 11.566 | 1.280× | 1.039× | 5.234× | 5.234× |
| Lookups | 9 | 0 | 9 | 77.309 | 88.850 | 11.542 | 1.190× | 1.056× | 1.845× | 1.845× |
| Sets | 2 | 0 | 2 | 49.592 | 50.485 | 0.893 | 1.019× | 1.019× | 1.025× | 1.025× |
| Distinct | 5 | 1 | 4 | 57.969 | 58.576 | 0.890 | 1.011× | 1.011× | 1.039× | 1.039× |
| Windows | 1 | 0 | 1 | 11.746 | 11.911 | 0.165 | 1.014× | 1.014× | 1.014× | 1.014× |
| All Parquet | 111 | 11 | 100 | 3943.040 | 4156.943 | 219.705 | 1.081× | 1.030× | 1.269× | 5.234× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 24.986 | +10.800 |
| uniform | 256 | `high_group` | 16.531 | +4.167 |
| uniform | 2048 | `point_lookup` | 16.215 | +5.322 |
| wide | 2048 | `scan_1` | 14.997 | +1.222 |
| skew | 2048 | `point_lookup` | 14.822 | +3.159 |
| clustered | 2048 | `point_lookup` | 14.548 | +1.130 |
| wide | 2048 | `scan_16` | 13.177 | +13.101 |
| tpch | 2048 | `q03` | 12.545 | +8.095 |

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
