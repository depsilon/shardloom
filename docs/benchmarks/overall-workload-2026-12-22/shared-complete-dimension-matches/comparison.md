# Where the retained changes helped and where time remains

[Control](../shared-integrated-control/README.md) · [Current](../shared-complete-dimension-matches/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 864.729 | 531.803 | 2.572× | 2.353× | 3.433× | 3.433× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 867.853 | 353.373 | 1.641× | 1.740× | 4.470× | 6.213× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 731.625 | 302.055 | 1.713× | 1.591× | 3.314× | 3.459× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 458.610 | 266.518 | 2.634× | 2.323× | 4.136× | 4.136× |
| Lookups and filters | 19 | 1 | 18 | 158.682 | 367.902 | 209.223 | 1.920× | 1.885× | 4.931× | 4.931× |
| Wide scans | 4 | 0 | 4 | 204.993 | 353.541 | 148.548 | 2.417× | 1.553× | 9.766× | 9.766× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 159.404 | 126.584 | 4.776× | 4.896× | 5.972× | 5.972× |
| Top-K | 9 | 2 | 7 | 263.112 | 321.887 | 103.679 | 1.501× | 1.464× | 3.575× | 3.575× |
| Sets | 2 | 0 | 2 | 36.130 | 51.814 | 15.684 | 1.422× | 1.425× | 1.522× | 1.522× |
| Windows | 1 | 0 | 1 | 4.359 | 12.548 | 8.189 | 2.879× | 2.879× | 2.879× | 2.879× |
| All common | 109 | 14 | 95 | 2293.637 | 4189.914 | 2065.656 | 1.906× | 1.955× | 4.470× | 9.766× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1419.640 | 869.000 | 2.761× | 2.353× | 5.972× | 6.213× |
| Distribution sensitivity | 33 | 8 | 25 | 563.995 | 839.586 | 348.086 | 1.636× | 1.885× | 3.575× | 4.475× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 606.866 | 286.691 | 1.799× | 1.641× | 3.459× | 3.459× |
| Projection & width | 12 | 2 | 10 | 395.566 | 519.421 | 168.758 | 1.475× | 1.447× | 9.766× | 9.766× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 263.342 | 163.330 | 2.567× | 2.879× | 4.931× | 4.931× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 214.392 | 123.994 | 2.390× | 2.504× | 3.741× | 3.741× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 326.668 | 105.797 | 1.180× | 1.284× | 2.406× | 2.406× |
| All common | 109 | 14 | 95 | 2293.637 | 4189.914 | 2065.656 | 1.906× | 1.955× | 4.470× | 9.766× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 11 | 69 | 1470.306 | 2443.606 | 1090.859 | 1.814× | 1.646× | 4.056× | 9.766× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1419.640 | 869.000 | 2.761× | 2.353× | 5.972× | 6.213× |
| Constrained | 8 | 3 | 5 | 272.691 | 326.668 | 105.797 | 1.180× | 1.284× | 2.406× | 2.406× |
| All common | 109 | 14 | 95 | 2293.637 | 4189.914 | 2065.656 | 1.906× | 1.955× | 4.470× | 9.766× |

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
| Later | 105 | 66 | 39 | 4333.315 | 3920.437 | 41.796 | 0.952× | 0.994× | 1.061× | 1.108× |
| First | 6 | 6 | 0 | 647.942 | 530.721 | 0.000 | 0.915× | 0.965× | 0.999× | 0.999× |
| All Parquet | 111 | 72 | 39 | 4981.257 | 4451.159 | 41.796 | 0.950× | 0.993× | 1.061× | 1.108× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 57 | 54 | 4353.088 | 3929.952 | 58.886 | 0.962× | 0.999× | 1.095× | 1.167× |
| Direct Vortex | 111 | 70 | 41 | 8447.281 | 7411.299 | 49.822 | 0.948× | 0.994× | 1.037× | 1.139× |
| ORC | 111 | 65 | 46 | 6832.061 | 5913.700 | 45.475 | 0.855× | 0.996× | 1.065× | 1.104× |
| Parquet | 111 | 72 | 39 | 4981.257 | 4451.159 | 41.796 | 0.950× | 0.993× | 1.061× | 1.108× |
| All inputs | 444 | 264 | 180 | 24613.687 | 21706.109 | 195.979 | 0.928× | 0.996× | 1.069× | 1.167× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 54 | 57 | 3958.365 | 3541.357 | 58.865 | 0.961× | 1.002× | 1.099× | 1.170× |
| Direct Vortex | 111 | 70 | 41 | 7919.735 | 6891.611 | 50.163 | 0.947× | 0.995× | 1.047× | 1.144× |
| ORC | 111 | 64 | 47 | 6440.057 | 5528.202 | 45.966 | 0.773× | 0.997× | 1.072× | 1.106× |
| Parquet | 111 | 69 | 42 | 4574.243 | 4053.979 | 42.037 | 0.949× | 0.993× | 1.062× | 1.111× |
| All inputs | 444 | 257 | 187 | 22892.401 | 20015.149 | 197.032 | 0.904× | 0.997× | 1.070× | 1.170× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 24 | 6 | 18 | 943.784 | 842.401 | 29.207 | 0.961× | 1.027× | 1.104× | 1.108× |
| Grouping | 25 | 14 | 11 | 798.471 | 793.219 | 6.063 | 0.996× | 0.998× | 1.026× | 1.046× |
| Wide scans | 4 | 3 | 1 | 354.569 | 353.541 | 3.521 | 0.993× | 0.989× | 1.041× | 1.041× |
| Lookups | 9 | 7 | 2 | 234.177 | 231.633 | 0.953 | 0.989× | 0.980× | 1.036× | 1.036× |
| Top-K | 9 | 6 | 3 | 323.908 | 321.887 | 0.936 | 0.991× | 0.997× | 1.012× | 1.012× |
| Distinct | 5 | 3 | 2 | 61.444 | 61.622 | 0.593 | 1.002× | 0.999× | 1.025× | 1.025× |
| Sets | 2 | 1 | 1 | 51.622 | 51.814 | 0.326 | 1.005× | 1.005× | 1.015× | 1.015× |
| TPC-H | 22 | 21 | 1 | 2059.335 | 1646.224 | 0.197 | 0.829× | 0.944× | 1.000× | 1.003× |
| Filters | 10 | 10 | 0 | 141.188 | 136.269 | 0.000 | 0.966× | 0.976× | 0.993× | 0.993× |
| Windows | 1 | 1 | 0 | 12.760 | 12.548 | 0.000 | 0.983× | 0.983× | 0.983× | 0.983× |
| All Parquet | 111 | 72 | 39 | 4981.257 | 4451.159 | 41.796 | 0.950× | 0.993× | 1.061× | 1.108× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 24 | 6 | 18 | 924.440 | 823.306 | 29.289 | 0.961× | 1.029× | 1.110× | 1.111× |
| Grouping | 25 | 14 | 11 | 725.027 | 723.236 | 6.092 | 0.998× | 0.999× | 1.028× | 1.046× |
| Wide scans | 4 | 3 | 1 | 298.665 | 300.229 | 3.519 | 1.001× | 0.989× | 1.041× | 1.041× |
| Lookups | 9 | 6 | 3 | 77.589 | 77.586 | 0.998 | 0.990× | 0.980× | 1.035× | 1.035× |
| Top-K | 9 | 6 | 3 | 315.841 | 313.735 | 0.899 | 0.991× | 0.997× | 1.012× | 1.012× |
| Distinct | 5 | 2 | 3 | 57.971 | 58.169 | 0.624 | 1.003× | 1.002× | 1.028× | 1.028× |
| Sets | 2 | 1 | 1 | 50.088 | 50.287 | 0.334 | 1.006× | 1.006× | 1.016× | 1.016× |
| TPC-H | 22 | 20 | 2 | 1979.081 | 1566.829 | 0.283 | 0.823× | 0.942× | 1.001× | 1.004× |
| Filters | 10 | 10 | 0 | 133.500 | 128.795 | 0.000 | 0.965× | 0.976× | 0.987× | 0.987× |
| Windows | 1 | 1 | 0 | 12.041 | 11.806 | 0.000 | 0.981× | 0.981× | 0.981× | 0.981× |
| All Parquet | 111 | 69 | 42 | 4574.243 | 4053.979 | 42.037 | 0.949× | 0.993× | 1.062× | 1.111× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| uniform | 256 | `wide_join_count` | 5.488 | +5.484 |
| wide | 2048 | `scan_16` | 3.521 | +3.519 |
| uniform | 2048 | `inner_100000` | 2.820 | +2.811 |
| uniform | 2048 | `inner_1000000` | 2.694 | +2.696 |
| uniform | 2048 | `left_10000` | 2.456 | +2.441 |
| skew | 2048 | `left_10000` | 2.320 | +2.344 |
| skew | 2048 | `inner_1000000` | 2.190 | +2.215 |
| uniform | 256 | `inner_1m` | 2.164 | +2.185 |

## Reproduce

From this directory, compare the two committed receipts without executing queries.

```sh
python3 ../compare_trials.py ../shared-integrated-control .
```

With the original worker receipt directory, add `--workers PATH` to check
the input identities, output digests, native reservations and no-fallback fields.
The [resource receipt](paired_resources.json) preserves these checks.
Sampled resident memory covers supervised processes together. A native grant
bounds tracked state. Neither quantity establishes a process memory cap.
There is no new CPU study, rival pass or ClickBench ranking here.
