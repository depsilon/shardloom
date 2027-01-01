# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-restricted-replay-domain/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 849.821 | 516.894 | 2.525× | 2.605× | 3.123× | 3.123× |
| Grouping and DISTINCT | 30 | 8 | 22 | 638.792 | 919.412 | 387.528 | 1.722× | 1.755× | 4.477× | 6.698× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 781.831 | 352.100 | 1.859× | 1.706× | 3.490× | 3.647× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 472.681 | 280.589 | 2.743× | 2.544× | 4.516× | 4.516× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 417.545 | 258.862 | 2.153× | 2.289× | 4.999× | 4.999× |
| Wide scans | 4 | 0 | 4 | 204.993 | 402.766 | 197.773 | 2.881× | 1.872× | 12.426× | 12.426× |
| Top-K | 9 | 2 | 7 | 263.112 | 331.550 | 112.364 | 1.549× | 1.481× | 3.581× | 3.581× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 125.780 | 92.961 | 3.832× | 3.832× | 3.847× | 3.847× |
| Sets | 2 | 0 | 2 | 36.130 | 52.081 | 15.950 | 1.429× | 1.433× | 1.527× | 1.527× |
| Windows | 1 | 0 | 1 | 4.359 | 12.653 | 8.293 | 2.903× | 2.903× | 2.903× | 2.903× |
| All common | 109 | 10 | 99 | 2293.637 | 4366.117 | 2223.314 | 2.016× | 2.173× | 4.477× | 12.426× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1425.051 | 874.411 | 2.803× | 2.605× | 4.516× | 6.698× |
| Distribution sensitivity | 33 | 6 | 27 | 563.995 | 904.530 | 405.741 | 1.739× | 1.927× | 3.647× | 4.677× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 607.793 | 287.457 | 1.872× | 1.772× | 3.490× | 3.490× |
| Projection & width | 12 | 2 | 10 | 395.566 | 578.500 | 226.860 | 1.699× | 1.620× | 12.426× | 12.426× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 274.329 | 174.317 | 2.684× | 2.903× | 4.999× | 4.999× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 218.944 | 128.547 | 2.466× | 2.530× | 3.799× | 3.799× |
| Constrained memory | 8 | 2 | 6 | 272.691 | 356.970 | 125.981 | 1.292× | 1.419× | 2.879× | 2.879× |
| All common | 109 | 10 | 99 | 2293.637 | 4366.117 | 2223.314 | 2.016× | 2.173× | 4.477× | 12.426× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 8 | 72 | 1470.306 | 2584.096 | 1222.922 | 1.933× | 1.855× | 4.464× | 12.426× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1425.051 | 874.411 | 2.803× | 2.605× | 4.516× | 6.698× |
| Constrained | 8 | 2 | 6 | 272.691 | 356.970 | 125.981 | 1.292× | 1.419× | 2.879× | 2.879× |
| All common | 109 | 10 | 99 | 2293.637 | 4366.117 | 2223.314 | 2.016× | 2.173× | 4.477× | 12.426× |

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
| Later | 105 | 5 | 100 | 3811.602 | 4030.538 | 233.512 | 1.071× | 1.042× | 1.226× | 2.081× |
| First | 6 | 0 | 6 | 530.061 | 615.586 | 85.525 | 1.180× | 1.203× | 1.282× | 1.282× |
| All Parquet | 111 | 5 | 106 | 4341.663 | 4646.124 | 319.037 | 1.076× | 1.045× | 1.242× | 2.081× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 20 | 91 | 3787.801 | 4392.648 | 630.781 | 1.117× | 1.041× | 1.704× | 3.285× |
| Direct Vortex | 111 | 30 | 81 | 7437.812 | 7909.716 | 511.882 | 1.058× | 1.022× | 1.315× | 1.820× |
| Parquet | 111 | 5 | 106 | 4341.663 | 4646.124 | 319.037 | 1.076× | 1.045× | 1.242× | 2.081× |
| ORC | 111 | 27 | 84 | 5742.514 | 5972.260 | 253.928 | 1.050× | 1.017× | 1.189× | 2.854× |
| All inputs | 444 | 82 | 362 | 21309.789 | 22920.748 | 1715.627 | 1.075× | 1.028× | 1.315× | 3.285× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 21 | 90 | 3400.636 | 3890.759 | 516.047 | 1.134× | 1.028× | 2.707× | 4.212× |
| Direct Vortex | 111 | 38 | 73 | 6920.638 | 7263.545 | 395.287 | 1.050× | 1.013× | 1.411× | 1.948× |
| Parquet | 111 | 6 | 105 | 3943.040 | 4118.229 | 193.879 | 1.060× | 1.030× | 1.185× | 2.706× |
| ORC | 111 | 37 | 74 | 5356.318 | 5453.706 | 126.136 | 1.034× | 1.006× | 1.079× | 4.172× |
| All inputs | 444 | 102 | 342 | 19620.632 | 20726.239 | 1231.348 | 1.069× | 1.020× | 1.311× | 4.212× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1584.897 | 1670.529 | 100.041 | 1.056× | 1.066× | 1.148× | 1.167× |
| Joins | 24 | 0 | 24 | 797.415 | 856.456 | 59.041 | 1.093× | 1.076× | 1.242× | 1.306× |
| Wide scans | 4 | 0 | 4 | 352.007 | 402.766 | 50.759 | 1.206× | 1.217× | 1.335× | 1.335× |
| Grouping | 25 | 1 | 24 | 791.651 | 839.011 | 47.449 | 1.055× | 1.029× | 1.172× | 1.177× |
| Lookups | 9 | 0 | 9 | 234.348 | 274.870 | 40.522 | 1.180× | 1.052× | 2.081× | 2.081× |
| Top-K | 9 | 2 | 7 | 321.553 | 331.550 | 10.075 | 1.035× | 1.018× | 1.163× | 1.163× |
| Filters | 10 | 0 | 10 | 134.854 | 142.675 | 7.821 | 1.075× | 1.042× | 1.228× | 1.228× |
| Distinct | 5 | 0 | 5 | 61.380 | 63.535 | 2.155 | 1.035× | 1.040× | 1.048× | 1.048× |
| Sets | 2 | 0 | 2 | 51.092 | 52.081 | 0.989 | 1.018× | 1.018× | 1.029× | 1.029× |
| Windows | 1 | 0 | 1 | 12.466 | 12.653 | 0.187 | 1.015× | 1.015× | 1.015× | 1.015× |
| All Parquet | 111 | 5 | 106 | 4341.663 | 4646.124 | 319.037 | 1.076× | 1.045× | 1.242× | 2.081× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1506.967 | 1553.195 | 63.888 | 1.035× | 1.042× | 1.126× | 1.175× |
| Grouping | 25 | 1 | 24 | 720.451 | 757.255 | 36.918 | 1.055× | 1.030× | 1.175× | 1.176× |
| Wide scans | 4 | 0 | 4 | 299.402 | 335.195 | 35.793 | 1.184× | 1.169× | 1.343× | 1.343× |
| Joins | 24 | 2 | 22 | 778.502 | 800.382 | 22.692 | 1.029× | 1.021× | 1.070× | 1.145× |
| Lookups | 9 | 0 | 9 | 77.309 | 92.022 | 14.713 | 1.230× | 1.068× | 2.706× | 2.706× |
| Top-K | 9 | 1 | 8 | 313.676 | 323.276 | 9.702 | 1.034× | 1.017× | 1.167× | 1.167× |
| Filters | 10 | 0 | 10 | 127.425 | 134.530 | 7.104 | 1.068× | 1.040× | 1.247× | 1.247× |
| Distinct | 5 | 0 | 5 | 57.969 | 59.944 | 1.975 | 1.034× | 1.040× | 1.045× | 1.045× |
| Sets | 2 | 0 | 2 | 49.592 | 50.535 | 0.943 | 1.017× | 1.017× | 1.029× | 1.029× |
| Windows | 1 | 0 | 1 | 11.746 | 11.897 | 0.151 | 1.013× | 1.013× | 1.013× | 1.013× |
| All Parquet | 111 | 6 | 105 | 3943.040 | 4118.229 | 193.879 | 1.060× | 1.030× | 1.185× | 2.706× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 22.941 | +7.171 |
| wide | 2048 | `scan_1` | 16.131 | +1.498 |
| skew | 2048 | `point_lookup` | 15.765 | +3.343 |
| uniform | 2048 | `point_lookup` | 15.020 | +4.117 |
| uniform | 256 | `high_group` | 13.375 | +3.481 |
| wide | 2048 | `scan_16` | 13.272 | +13.206 |
| wide | 2048 | `scan_32` | 13.165 | +13.063 |
| tpch | 2048 | `q18` | 11.930 | +11.402 |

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
