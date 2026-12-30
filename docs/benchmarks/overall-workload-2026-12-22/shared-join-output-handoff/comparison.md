# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-join-output-handoff/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 788.355 | 455.428 | 2.336× | 2.391× | 3.043× | 3.043× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 877.063 | 358.883 | 1.662× | 1.747× | 4.414× | 6.285× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 744.302 | 314.783 | 1.746× | 1.606× | 3.553× | 3.680× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 450.874 | 258.782 | 2.588× | 2.337× | 4.096× | 4.096× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 377.449 | 218.767 | 1.963× | 1.913× | 5.058× | 5.058× |
| Wide scans | 4 | 0 | 4 | 204.993 | 353.355 | 148.362 | 2.417× | 1.571× | 9.778× | 9.778× |
| Top-K | 9 | 2 | 7 | 263.112 | 325.557 | 106.279 | 1.518× | 1.499× | 3.637× | 3.637× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 124.852 | 92.033 | 3.804× | 3.804× | 3.813× | 3.813× |
| Sets | 2 | 0 | 2 | 36.130 | 51.654 | 15.523 | 1.419× | 1.421× | 1.509× | 1.509× |
| Windows | 1 | 0 | 1 | 4.359 | 12.601 | 8.242 | 2.891× | 2.891× | 2.891× | 2.891× |
| All common | 109 | 13 | 96 | 2293.637 | 4106.063 | 1977.082 | 1.899× | 1.913× | 4.096× | 9.778× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1341.043 | 790.403 | 2.636× | 2.391× | 4.096× | 6.285× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 860.930 | 366.290 | 1.674× | 1.913× | 3.680× | 4.693× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 581.873 | 261.748 | 1.776× | 1.706× | 3.553× | 3.553× |
| Projection & width | 12 | 2 | 10 | 395.566 | 520.961 | 169.229 | 1.487× | 1.452× | 9.778× | 9.778× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 263.876 | 163.864 | 2.575× | 2.891× | 5.058× | 5.058× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 213.877 | 123.479 | 2.375× | 2.522× | 3.791× | 3.791× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 323.503 | 102.069 | 1.174× | 1.290× | 2.410× | 2.410× |
| All common | 109 | 13 | 96 | 2293.637 | 4106.063 | 1977.082 | 1.899× | 1.913× | 4.096× | 9.778× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 10 | 70 | 1470.306 | 2441.517 | 1084.609 | 1.829× | 1.706× | 4.069× | 9.778× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1341.043 | 790.403 | 2.636× | 2.391× | 4.096× | 6.285× |
| Constrained | 8 | 3 | 5 | 272.691 | 323.503 | 102.069 | 1.174× | 1.290× | 2.410× | 2.410× |
| All common | 109 | 13 | 96 | 2293.637 | 4106.063 | 1977.082 | 1.899× | 1.913× | 4.096× | 9.778× |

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
| Later | 105 | 15 | 90 | 3811.602 | 3831.649 | 57.702 | 1.015× | 1.018× | 1.045× | 1.101× |
| First | 6 | 2 | 4 | 530.061 | 535.749 | 7.575 | 1.010× | 1.010× | 1.050× | 1.050× |
| All Parquet | 111 | 17 | 94 | 4341.663 | 4367.397 | 65.277 | 1.014× | 1.018× | 1.049× | 1.101× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 17 | 94 | 4341.663 | 4367.397 | 65.277 | 1.014× | 1.018× | 1.049× | 1.101× |
| ORC | 111 | 33 | 78 | 5742.514 | 5756.679 | 57.045 | 1.008× | 1.009× | 1.042× | 1.073× |
| Arrow IPC | 111 | 51 | 60 | 3787.801 | 3770.478 | 37.901 | 0.997× | 1.001× | 1.046× | 1.153× |
| Direct Vortex | 111 | 81 | 30 | 7437.812 | 7302.106 | 28.352 | 0.989× | 0.988× | 1.032× | 1.157× |
| All inputs | 444 | 182 | 262 | 21309.789 | 21196.660 | 188.575 | 1.002× | 1.004× | 1.043× | 1.157× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 17 | 94 | 3943.040 | 3964.848 | 59.918 | 1.015× | 1.018× | 1.050× | 1.101× |
| ORC | 111 | 35 | 76 | 5356.318 | 5365.238 | 50.538 | 1.007× | 1.007× | 1.047× | 1.073× |
| Arrow IPC | 111 | 55 | 56 | 3400.636 | 3372.324 | 28.004 | 0.994× | 1.000× | 1.046× | 1.158× |
| Direct Vortex | 111 | 85 | 26 | 6920.638 | 6785.182 | 27.343 | 0.987× | 0.985× | 1.034× | 1.169× |
| All inputs | 444 | 192 | 252 | 19620.632 | 19487.592 | 165.804 | 1.001× | 1.003× | 1.043× | 1.169× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 24 | 1 | 23 | 797.415 | 815.563 | 19.413 | 1.024× | 1.021× | 1.055× | 1.101× |
| TPC-H | 22 | 9 | 13 | 1584.897 | 1567.379 | 18.020 | 0.992× | 1.007× | 1.042× | 1.056× |
| Grouping | 25 | 2 | 23 | 791.651 | 801.214 | 11.022 | 1.017× | 1.014× | 1.044× | 1.049× |
| Filters | 10 | 1 | 9 | 134.854 | 139.499 | 4.664 | 1.030× | 1.036× | 1.055× | 1.055× |
| Lookups | 9 | 1 | 8 | 234.348 | 237.951 | 4.393 | 1.019× | 1.018× | 1.050× | 1.050× |
| Top-K | 9 | 1 | 8 | 321.553 | 325.557 | 4.007 | 1.014× | 1.012× | 1.034× | 1.034× |
| Wide scans | 4 | 1 | 3 | 352.007 | 353.355 | 1.551 | 1.012× | 1.005× | 1.038× | 1.038× |
| Distinct | 5 | 1 | 4 | 61.380 | 62.625 | 1.509 | 1.021× | 1.032× | 1.035× | 1.035× |
| Sets | 2 | 0 | 2 | 51.092 | 51.654 | 0.562 | 1.010× | 1.010× | 1.016× | 1.016× |
| Windows | 1 | 0 | 1 | 12.466 | 12.601 | 0.135 | 1.011× | 1.011× | 1.011× | 1.011× |
| All Parquet | 111 | 17 | 94 | 4341.663 | 4367.397 | 65.277 | 1.014× | 1.018× | 1.049× | 1.101× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 24 | 1 | 23 | 778.502 | 796.167 | 18.959 | 1.025× | 1.023× | 1.056× | 1.101× |
| TPC-H | 22 | 9 | 13 | 1506.967 | 1487.492 | 16.379 | 0.991× | 1.006× | 1.042× | 1.057× |
| Grouping | 25 | 1 | 24 | 720.451 | 731.340 | 11.255 | 1.018× | 1.016× | 1.043× | 1.053× |
| Filters | 10 | 1 | 9 | 127.425 | 131.960 | 4.544 | 1.032× | 1.038× | 1.068× | 1.068× |
| Top-K | 9 | 2 | 7 | 313.676 | 317.537 | 3.865 | 1.014× | 1.011× | 1.035× | 1.035× |
| Lookups | 9 | 0 | 9 | 77.309 | 79.162 | 1.854 | 1.025× | 1.026× | 1.050× | 1.050× |
| Distinct | 5 | 1 | 4 | 57.969 | 59.144 | 1.429 | 1.021× | 1.031× | 1.036× | 1.036× |
| Wide scans | 4 | 2 | 2 | 299.402 | 300.044 | 0.970 | 1.007× | 1.000× | 1.037× | 1.037× |
| Sets | 2 | 0 | 2 | 49.592 | 50.129 | 0.537 | 1.010× | 1.010× | 1.016× | 1.016× |
| Windows | 1 | 0 | 1 | 11.746 | 11.873 | 0.127 | 1.011× | 1.011× | 1.011× | 1.011× |
| All Parquet | 111 | 17 | 94 | 3943.040 | 3964.848 | 59.918 | 1.015× | 1.018× | 1.050× | 1.101× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| skew | 2048 | `join_10k` | 4.158 | +4.077 |
| tpch | 2048 | `q01` | 3.800 | +2.507 |
| tpch | 2048 | `q18` | 3.273 | +3.260 |
| clustered | 2048 | `point_lookup` | 2.477 | +0.053 |
| tpch | 2048 | `q19` | 2.458 | +2.408 |
| uniform | 2048 | `inner_100000` | 2.183 | +2.173 |
| tpch | 2048 | `q22` | 1.878 | +1.843 |
| wide | 2048 | `top_32` | 1.284 | +1.277 |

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
