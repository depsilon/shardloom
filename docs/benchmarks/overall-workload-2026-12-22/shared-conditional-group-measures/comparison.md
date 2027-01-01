# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-conditional-group-measures/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 822.784 | 489.858 | 2.424× | 2.370× | 3.042× | 3.042× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 846.050 | 325.468 | 1.618× | 1.761× | 3.868× | 6.270× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 737.875 | 308.145 | 1.735× | 1.599× | 3.420× | 3.505× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 458.724 | 266.632 | 2.629× | 2.332× | 4.168× | 4.168× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 374.283 | 215.601 | 1.955× | 1.878× | 5.049× | 5.049× |
| Wide scans | 4 | 0 | 4 | 204.993 | 354.773 | 149.780 | 2.421× | 1.581× | 9.739× | 9.739× |
| Top-K | 9 | 2 | 7 | 263.112 | 326.640 | 106.801 | 1.522× | 1.513× | 3.602× | 3.602× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 125.065 | 92.246 | 3.810× | 3.810× | 3.822× | 3.822× |
| Sets | 2 | 0 | 2 | 36.130 | 52.545 | 16.414 | 1.442× | 1.445× | 1.540× | 1.540× |
| Windows | 1 | 0 | 1 | 4.359 | 12.588 | 8.229 | 2.888× | 2.888× | 2.888× | 2.888× |
| All common | 109 | 12 | 97 | 2293.637 | 4111.328 | 1979.174 | 1.892× | 1.942× | 3.868× | 9.739× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1381.819 | 831.179 | 2.702× | 2.370× | 4.168× | 6.270× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 857.191 | 361.454 | 1.670× | 1.878× | 3.602× | 4.656× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 580.161 | 259.825 | 1.771× | 1.687× | 3.505× | 3.505× |
| Projection & width | 12 | 2 | 10 | 395.566 | 523.171 | 170.878 | 1.489× | 1.446× | 9.739× | 9.739× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 229.745 | 129.734 | 2.374× | 2.654× | 5.049× | 5.049× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 214.527 | 124.129 | 2.387× | 2.512× | 3.836× | 3.836× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 324.714 | 101.974 | 1.181× | 1.289× | 2.406× | 2.406× |
| All common | 109 | 12 | 97 | 2293.637 | 4111.328 | 1979.174 | 1.892× | 1.942× | 3.868× | 9.739× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 9 | 71 | 1470.306 | 2404.795 | 1046.021 | 1.807× | 1.687× | 3.836× | 9.739× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1381.819 | 831.179 | 2.702× | 2.370× | 4.168× | 6.270× |
| Constrained | 8 | 3 | 5 | 272.691 | 324.714 | 101.974 | 1.181× | 1.289× | 2.406× | 2.406× |
| All common | 109 | 12 | 97 | 2293.637 | 4111.328 | 1979.174 | 1.892× | 1.942× | 3.868× | 9.739× |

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
| Later | 105 | 10 | 95 | 3811.602 | 3839.575 | 66.922 | 1.011× | 1.020× | 1.044× | 1.060× |
| First | 6 | 3 | 3 | 530.061 | 534.059 | 6.868 | 1.004× | 0.999× | 1.042× | 1.042× |
| All Parquet | 111 | 13 | 98 | 4341.663 | 4373.634 | 73.790 | 1.011× | 1.020× | 1.044× | 1.060× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 50 | 61 | 3787.801 | 3813.923 | 79.993 | 0.999× | 1.002× | 1.109× | 1.180× |
| Parquet | 111 | 13 | 98 | 4341.663 | 4373.634 | 73.790 | 1.011× | 1.020× | 1.044× | 1.060× |
| ORC | 111 | 37 | 74 | 5742.514 | 5753.077 | 69.884 | 1.001× | 1.007× | 1.053× | 1.126× |
| Direct Vortex | 111 | 83 | 28 | 7437.812 | 7233.487 | 38.075 | 0.977× | 0.989× | 1.040× | 1.112× |
| All inputs | 444 | 183 | 261 | 21309.789 | 21174.121 | 261.743 | 0.997× | 1.005× | 1.051× | 1.180× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 11 | 100 | 3943.040 | 3974.862 | 70.923 | 1.013× | 1.020× | 1.052× | 1.068× |
| Arrow IPC | 111 | 52 | 59 | 3400.636 | 3411.914 | 65.647 | 0.997× | 1.001× | 1.112× | 1.181× |
| ORC | 111 | 38 | 73 | 5356.318 | 5359.674 | 62.795 | 1.003× | 1.006× | 1.054× | 1.323× |
| Direct Vortex | 111 | 82 | 29 | 6920.638 | 6708.956 | 31.440 | 0.974× | 0.986× | 1.040× | 1.064× |
| All inputs | 444 | 183 | 261 | 19620.632 | 19455.406 | 230.804 | 0.996× | 1.005× | 1.051× | 1.323× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 3 | 19 | 1584.897 | 1608.886 | 26.717 | 1.016× | 1.018× | 1.044× | 1.057× |
| Joins | 24 | 2 | 22 | 797.415 | 810.741 | 14.879 | 1.020× | 1.020× | 1.044× | 1.060× |
| Grouping | 25 | 3 | 22 | 791.651 | 770.431 | 14.346 | 0.985× | 1.022× | 1.049× | 1.050× |
| Top-K | 9 | 0 | 9 | 321.553 | 326.640 | 5.087 | 1.017× | 1.020× | 1.029× | 1.029× |
| Filters | 10 | 1 | 9 | 134.854 | 138.460 | 3.606 | 1.027× | 1.027× | 1.051× | 1.051× |
| Lookups | 9 | 2 | 7 | 234.348 | 235.823 | 3.137 | 1.013× | 1.013× | 1.042× | 1.042× |
| Wide scans | 4 | 1 | 3 | 352.007 | 354.773 | 2.989 | 1.013× | 1.007× | 1.042× | 1.042× |
| Distinct | 5 | 1 | 4 | 61.380 | 62.747 | 1.453 | 1.023× | 1.032× | 1.036× | 1.036× |
| Sets | 2 | 0 | 2 | 51.092 | 52.545 | 1.453 | 1.027× | 1.027× | 1.037× | 1.037× |
| Windows | 1 | 0 | 1 | 12.466 | 12.588 | 0.122 | 1.010× | 1.010× | 1.010× | 1.010× |
| All Parquet | 111 | 13 | 98 | 4341.663 | 4373.634 | 73.790 | 1.011× | 1.020× | 1.044× | 1.060× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 3 | 19 | 1506.967 | 1529.644 | 25.447 | 1.016× | 1.018× | 1.044× | 1.058× |
| Joins | 24 | 2 | 22 | 778.502 | 791.591 | 14.671 | 1.020× | 1.019× | 1.048× | 1.068× |
| Grouping | 25 | 2 | 23 | 720.451 | 700.741 | 14.639 | 0.986× | 1.022× | 1.052× | 1.053× |
| Top-K | 9 | 0 | 9 | 313.676 | 318.617 | 4.941 | 1.017× | 1.019× | 1.029× | 1.029× |
| Filters | 10 | 1 | 9 | 127.425 | 130.818 | 3.395 | 1.028× | 1.027× | 1.063× | 1.063× |
| Wide scans | 4 | 2 | 2 | 299.402 | 301.730 | 2.617 | 1.010× | 1.003× | 1.041× | 1.041× |
| Lookups | 9 | 0 | 9 | 77.309 | 79.608 | 2.299 | 1.030× | 1.026× | 1.062× | 1.062× |
| Sets | 2 | 0 | 2 | 49.592 | 51.005 | 1.413 | 1.027× | 1.027× | 1.038× | 1.038× |
| Distinct | 5 | 1 | 4 | 57.969 | 59.256 | 1.394 | 1.023× | 1.032× | 1.039× | 1.039× |
| Windows | 1 | 0 | 1 | 11.746 | 11.852 | 0.105 | 1.009× | 1.009× | 1.009× | 1.009× |
| All Parquet | 111 | 11 | 100 | 3943.040 | 3974.862 | 70.923 | 1.013× | 1.020× | 1.052× | 1.068× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 4.531 | +3.543 |
| tpch | 2048 | `q18` | 3.050 | +3.069 |
| tpch | 2048 | `q21` | 2.800 | +2.796 |
| tpch | 2048 | `q19` | 2.560 | +2.493 |
| clustered | 2048 | `point_lookup` | 2.071 | +0.055 |
| tpch | 2048 | `q08` | 2.003 | +1.941 |
| tpch | 2048 | `q22` | 1.900 | +1.877 |
| wide | 2048 | `scan_32` | 1.700 | +1.658 |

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
