# Where the retained changes helped and where time remains

[Control](../shared-grouped-dimension-contributions/README.md) · [Current](../shared-sealed-dimension-matches/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 818.192 | 485.266 | 2.407× | 2.358× | 3.032× | 3.032× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 865.590 | 349.889 | 1.633× | 1.690× | 4.443× | 6.149× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 724.226 | 294.957 | 1.699× | 1.577× | 3.343× | 3.450× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 446.659 | 254.567 | 2.567× | 2.269× | 4.137× | 4.137× |
| Lookups and filters | 19 | 1 | 18 | 158.682 | 369.202 | 210.552 | 1.916× | 1.845× | 4.872× | 4.872× |
| Wide scans | 4 | 0 | 4 | 204.993 | 352.007 | 147.014 | 2.389× | 1.541× | 9.694× | 9.694× |
| Top-K | 9 | 2 | 7 | 263.112 | 321.553 | 103.992 | 1.497× | 1.484× | 3.516× | 3.516× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 123.521 | 90.702 | 3.764× | 3.764× | 3.771× | 3.771× |
| Sets | 2 | 0 | 2 | 36.130 | 51.092 | 14.961 | 1.405× | 1.407× | 1.485× | 1.485× |
| Windows | 1 | 0 | 1 | 4.359 | 12.466 | 8.106 | 2.860× | 2.860× | 2.860× | 2.860× |
| All common | 109 | 14 | 95 | 2293.637 | 4084.509 | 1960.006 | 1.872× | 1.911× | 4.137× | 9.694× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1362.361 | 811.721 | 2.660× | 2.358× | 4.137× | 6.149× |
| Distribution sensitivity | 33 | 8 | 25 | 563.995 | 842.083 | 349.680 | 1.633× | 1.845× | 3.516× | 4.468× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 571.696 | 251.822 | 1.738× | 1.673× | 3.450× | 3.450× |
| Projection & width | 12 | 2 | 10 | 395.566 | 517.120 | 167.105 | 1.465× | 1.439× | 9.694× | 9.694× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 260.383 | 160.371 | 2.530× | 2.860× | 4.872× | 4.872× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 209.708 | 119.310 | 2.327× | 2.484× | 3.709× | 3.709× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 321.157 | 99.997 | 1.167× | 1.270× | 2.445× | 2.445× |
| All common | 109 | 14 | 95 | 2293.637 | 4084.509 | 1960.006 | 1.872× | 1.911× | 4.137× | 9.694× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 11 | 69 | 1470.306 | 2400.990 | 1048.288 | 1.790× | 1.673× | 4.013× | 9.694× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1362.361 | 811.721 | 2.660× | 2.358× | 4.137× | 6.149× |
| Constrained | 8 | 3 | 5 | 272.691 | 321.157 | 99.997 | 1.167× | 1.270× | 2.445× | 2.445× |
| All common | 109 | 14 | 95 | 2293.637 | 4084.509 | 1960.006 | 1.872× | 1.911× | 4.137× | 9.694× |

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
| Later | 105 | 86 | 19 | 3859.164 | 3811.602 | 8.086 | 0.984× | 0.987× | 1.010× | 1.044× |
| First | 6 | 4 | 2 | 535.310 | 530.061 | 2.250 | 0.990× | 0.991× | 1.029× | 1.029× |
| All Parquet | 111 | 90 | 21 | 4394.474 | 4341.663 | 10.336 | 0.984× | 0.987× | 1.012× | 1.044× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct Vortex | 111 | 60 | 51 | 7368.918 | 7437.812 | 130.102 | 1.001× | 0.998× | 1.053× | 1.125× |
| ORC | 111 | 72 | 39 | 5782.569 | 5742.514 | 18.650 | 0.993× | 0.995× | 1.018× | 1.041× |
| Arrow IPC | 111 | 81 | 30 | 3882.535 | 3787.801 | 14.362 | 0.984× | 0.989× | 1.045× | 1.117× |
| Parquet | 111 | 90 | 21 | 4394.474 | 4341.663 | 10.336 | 0.984× | 0.987× | 1.012× | 1.044× |
| All inputs | 444 | 303 | 141 | 21428.495 | 21309.789 | 173.451 | 0.990× | 0.992× | 1.032× | 1.125× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct Vortex | 111 | 56 | 55 | 6842.574 | 6920.638 | 132.290 | 1.002× | 0.998× | 1.054× | 1.127× |
| ORC | 111 | 72 | 39 | 5390.480 | 5356.318 | 16.936 | 0.994× | 0.995× | 1.017× | 1.042× |
| Arrow IPC | 111 | 77 | 34 | 3473.831 | 3400.636 | 16.262 | 0.986× | 0.992× | 1.050× | 1.122× |
| Parquet | 111 | 91 | 20 | 3991.193 | 3943.040 | 8.317 | 0.984× | 0.988× | 1.011× | 1.044× |
| All inputs | 444 | 296 | 148 | 19698.078 | 19620.632 | 173.805 | 0.991× | 0.992× | 1.037× | 1.127× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 19 | 3 | 1605.624 | 1584.897 | 3.240 | 0.986× | 0.989× | 1.003× | 1.044× |
| Joins | 24 | 18 | 6 | 812.939 | 797.415 | 2.571 | 0.975× | 0.987× | 1.019× | 1.025× |
| Lookups | 9 | 6 | 3 | 237.838 | 234.348 | 1.729 | 0.988× | 0.999× | 1.029× | 1.029× |
| Wide scans | 4 | 2 | 2 | 351.594 | 352.007 | 1.273 | 0.996× | 0.998× | 1.005× | 1.005× |
| Grouping | 25 | 20 | 5 | 797.054 | 791.651 | 1.032 | 0.990× | 0.991× | 1.007× | 1.009× |
| Top-K | 9 | 7 | 2 | 324.092 | 321.553 | 0.492 | 0.992× | 0.987× | 1.012× | 1.012× |
| Distinct | 5 | 5 | 0 | 62.873 | 61.380 | 0.000 | 0.976× | 0.981× | 0.996× | 0.996× |
| Filters | 10 | 10 | 0 | 137.797 | 134.854 | 0.000 | 0.977× | 0.978× | 0.989× | 0.989× |
| Sets | 2 | 2 | 0 | 52.073 | 51.092 | 0.000 | 0.983× | 0.983× | 0.992× | 0.992× |
| Windows | 1 | 1 | 0 | 12.591 | 12.466 | 0.000 | 0.990× | 0.990× | 0.990× | 0.990× |
| All Parquet | 111 | 90 | 21 | 4394.474 | 4341.663 | 10.336 | 0.984× | 0.987× | 1.012× | 1.044× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 19 | 3 | 1526.390 | 1506.967 | 3.290 | 0.986× | 0.988× | 1.003× | 1.044× |
| Joins | 24 | 18 | 6 | 793.224 | 778.502 | 2.629 | 0.975× | 0.988× | 1.020× | 1.027× |
| Wide scans | 4 | 2 | 2 | 298.524 | 299.402 | 1.379 | 0.996× | 0.997× | 1.005× | 1.005× |
| Grouping | 25 | 21 | 4 | 726.544 | 720.451 | 0.493 | 0.989× | 0.990× | 1.003× | 1.009× |
| Top-K | 9 | 7 | 2 | 316.027 | 313.676 | 0.481 | 0.993× | 0.988× | 1.012× | 1.012× |
| Lookups | 9 | 6 | 3 | 78.583 | 77.309 | 0.045 | 0.979× | 0.977× | 1.003× | 1.003× |
| Distinct | 5 | 5 | 0 | 59.408 | 57.969 | 0.000 | 0.975× | 0.981× | 0.997× | 0.997× |
| Filters | 10 | 10 | 0 | 130.156 | 127.425 | 0.000 | 0.979× | 0.981× | 0.990× | 0.990× |
| Sets | 2 | 2 | 0 | 50.496 | 49.592 | 0.000 | 0.984× | 0.984× | 0.995× | 0.995× |
| Windows | 1 | 1 | 0 | 11.841 | 11.746 | 0.000 | 0.992× | 0.992× | 0.992× | 0.992× |
| All Parquet | 111 | 91 | 20 | 3991.193 | 3943.040 | 8.317 | 0.984× | 0.988× | 1.011× | 1.044× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q14` | 3.139 | +3.146 |
| skew | 2048 | `point_lookup` | 1.709 | -0.246 |
| wide | 2048 | `scan_32` | 0.895 | +0.980 |
| uniform | 2048 | `left_10000` | 0.633 | +0.660 |
| uniform | 2048 | `star_group` | 0.608 | +0.646 |
| uniform | 256 | `high_group` | 0.541 | -0.407 |
| skew | 2048 | `inner_100` | 0.464 | +0.417 |
| skew | 2048 | `left_10000` | 0.452 | +0.460 |

## Reproduce

From this directory, compare the two committed receipts without executing queries.

```sh
python3 ../compare_trials.py ../shared-grouped-dimension-contributions .
```

With the original worker receipt directory, add `--workers PATH` to check
the input identities, output digests, native reservations and no-fallback fields.
The [resource receipt](paired_resources.json) preserves these checks.
Sampled resident memory covers supervised processes together. A native grant
bounds tracked state. Neither quantity establishes a process memory cap.
There is no new CPU study, rival pass or ClickBench ranking here.
