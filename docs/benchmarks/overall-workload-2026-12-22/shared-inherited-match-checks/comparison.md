# Where the retained changes helped and where time remains

[Control](../shared-bound-filter-terms/README.md) · [Current](../shared-inherited-match-checks/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 857.316 | 524.389 | 2.532× | 2.387× | 3.443× | 3.443× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 869.481 | 353.365 | 1.649× | 1.754× | 4.416× | 6.185× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 728.440 | 298.879 | 1.710× | 1.585× | 3.355× | 3.435× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 457.669 | 265.577 | 2.615× | 2.355× | 4.154× | 4.154× |
| Lookups and filters | 19 | 1 | 18 | 158.682 | 371.592 | 212.926 | 1.938× | 1.927× | 4.841× | 4.841× |
| Wide scans | 4 | 0 | 4 | 204.993 | 350.177 | 145.184 | 2.394× | 1.545× | 9.784× | 9.784× |
| Top-K | 9 | 2 | 7 | 263.112 | 323.860 | 105.813 | 1.510× | 1.484× | 3.563× | 3.563× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 124.637 | 91.818 | 3.796× | 3.796× | 3.832× | 3.832× |
| Sets | 2 | 0 | 2 | 36.130 | 51.548 | 15.417 | 1.414× | 1.418× | 1.513× | 1.513× |
| Windows | 1 | 0 | 1 | 4.359 | 12.677 | 8.318 | 2.908× | 2.908× | 2.908× | 2.908× |
| All common | 109 | 14 | 95 | 2293.637 | 4147.397 | 2021.685 | 1.899× | 1.960× | 4.154× | 9.784× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1378.665 | 828.025 | 2.691× | 2.387× | 4.154× | 6.185× |
| Distribution sensitivity | 33 | 8 | 25 | 563.995 | 848.306 | 355.562 | 1.653× | 1.927× | 3.563× | 4.554× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 608.948 | 288.781 | 1.803× | 1.658× | 3.443× | 3.443× |
| Projection & width | 12 | 2 | 10 | 395.566 | 516.649 | 166.147 | 1.476× | 1.432× | 9.784× | 9.784× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 262.235 | 162.224 | 2.560× | 2.908× | 4.841× | 4.841× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 211.152 | 120.754 | 2.343× | 2.477× | 3.819× | 3.819× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 321.443 | 100.193 | 1.169× | 1.291× | 2.368× | 2.368× |
| All common | 109 | 14 | 95 | 2293.637 | 4147.397 | 2021.685 | 1.899× | 1.960× | 4.154× | 9.784× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 11 | 69 | 1470.306 | 2447.289 | 1093.468 | 1.818× | 1.658× | 4.056× | 9.784× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1378.665 | 828.025 | 2.691× | 2.387× | 4.154× | 6.185× |
| Constrained | 8 | 3 | 5 | 272.691 | 321.443 | 100.193 | 1.169× | 1.291× | 2.368× | 2.368× |
| All common | 109 | 14 | 95 | 2293.637 | 4147.397 | 2021.685 | 1.899× | 1.960× | 4.154× | 9.784× |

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
| Later | 105 | 65 | 40 | 3892.671 | 3876.587 | 12.169 | 0.996× | 0.996× | 1.015× | 1.052× |
| First | 6 | 6 | 0 | 535.460 | 530.399 | 0.000 | 0.991× | 0.993× | 0.999× | 0.999× |
| All Parquet | 111 | 71 | 40 | 4428.131 | 4406.987 | 12.169 | 0.995× | 0.996× | 1.015× | 1.052× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct Vortex | 111 | 64 | 47 | 7464.531 | 7446.908 | 50.978 | 0.998× | 0.996× | 1.036× | 1.070× |
| ORC | 111 | 61 | 50 | 5860.122 | 5852.330 | 36.262 | 0.998× | 0.998× | 1.030× | 1.068× |
| Parquet | 111 | 71 | 40 | 4428.131 | 4406.987 | 12.169 | 0.995× | 0.996× | 1.015× | 1.052× |
| Arrow IPC | 111 | 96 | 15 | 4222.040 | 3866.994 | 5.759 | 0.932× | 0.960× | 1.026× | 1.078× |
| All inputs | 444 | 292 | 152 | 21974.825 | 21573.219 | 105.168 | 0.981× | 0.993× | 1.026× | 1.078× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct Vortex | 111 | 64 | 47 | 6941.303 | 6922.997 | 47.412 | 0.996× | 0.995× | 1.032× | 1.075× |
| ORC | 111 | 63 | 48 | 5471.307 | 5465.513 | 32.618 | 0.997× | 0.997× | 1.026× | 1.068× |
| Parquet | 111 | 69 | 42 | 4026.145 | 4008.104 | 12.262 | 0.995× | 0.996× | 1.015× | 1.054× |
| Arrow IPC | 111 | 94 | 17 | 3808.088 | 3479.303 | 6.272 | 0.919× | 0.962× | 1.028× | 1.084× |
| All inputs | 444 | 290 | 154 | 20246.842 | 19875.918 | 98.564 | 0.976× | 0.993× | 1.026× | 1.084× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 10 | 12 | 1603.800 | 1603.551 | 5.734 | 0.999× | 1.001× | 1.015× | 1.016× |
| Joins | 24 | 15 | 9 | 844.572 | 836.856 | 1.764 | 0.994× | 0.996× | 1.010× | 1.011× |
| Wide scans | 4 | 3 | 1 | 351.558 | 350.177 | 1.280 | 0.993× | 0.993× | 1.015× | 1.015× |
| Lookups | 9 | 7 | 2 | 234.570 | 234.429 | 1.131 | 1.002× | 0.998× | 1.052× | 1.052× |
| Grouping | 25 | 20 | 5 | 802.431 | 794.288 | 0.701 | 0.991× | 0.992× | 1.007× | 1.008× |
| Top-K | 9 | 3 | 6 | 325.233 | 323.860 | 0.649 | 0.998× | 1.001× | 1.010× | 1.010× |
| Distinct | 5 | 2 | 3 | 62.159 | 62.437 | 0.469 | 1.004× | 1.001× | 1.023× | 1.023× |
| Filters | 10 | 8 | 2 | 138.809 | 137.163 | 0.440 | 0.991× | 0.991× | 1.016× | 1.016× |
| Sets | 2 | 2 | 0 | 52.282 | 51.548 | 0.000 | 0.985× | 0.985× | 0.993× | 0.993× |
| Windows | 1 | 1 | 0 | 12.718 | 12.677 | 0.000 | 0.997× | 0.997× | 0.997× | 0.997× |
| All Parquet | 111 | 71 | 40 | 4428.131 | 4406.987 | 12.169 | 0.995× | 0.996× | 1.015× | 1.052× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 10 | 12 | 1524.063 | 1523.943 | 5.566 | 0.999× | 1.001× | 1.015× | 1.016× |
| Joins | 24 | 16 | 8 | 825.251 | 817.729 | 1.932 | 0.994× | 0.996× | 1.011× | 1.012× |
| Wide scans | 4 | 2 | 2 | 297.656 | 296.659 | 1.250 | 0.995× | 0.997× | 1.014× | 1.014× |
| Lookups | 9 | 5 | 4 | 77.341 | 78.235 | 1.200 | 1.001× | 0.993× | 1.054× | 1.054× |
| Grouping | 25 | 20 | 5 | 732.206 | 725.266 | 0.749 | 0.991× | 0.992× | 1.008× | 1.008× |
| Top-K | 9 | 3 | 6 | 317.164 | 315.829 | 0.601 | 0.998× | 1.001× | 1.008× | 1.008× |
| Distinct | 5 | 2 | 3 | 58.667 | 58.978 | 0.489 | 1.005× | 1.001× | 1.023× | 1.023× |
| Filters | 10 | 8 | 2 | 131.130 | 129.478 | 0.476 | 0.992× | 0.990× | 1.018× | 1.018× |
| Sets | 2 | 2 | 0 | 50.704 | 50.047 | 0.000 | 0.986× | 0.986× | 0.993× | 0.993× |
| Windows | 1 | 1 | 0 | 11.962 | 11.940 | 0.000 | 0.998× | 0.998× | 0.998× | 0.998× |
| All Parquet | 111 | 69 | 42 | 4026.145 | 4008.104 | 12.262 | 0.995× | 0.996× | 1.015× | 1.054× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q18` | 1.506 | +1.475 |
| tpch | 2048 | `q08` | 1.393 | +1.382 |
| wide | 2048 | `scan_16` | 1.280 | +1.223 |
| skew | 2048 | `lookup_hot` | 1.034 | +1.029 |
| tpch | 2048 | `q17` | 0.720 | +0.660 |
| tpch | 2048 | `q07` | 0.603 | +0.594 |
| uniform | 2048 | `star_group` | 0.522 | +0.510 |
| skew | 2048 | `inner_100` | 0.380 | +0.413 |

## Reproduce

From this directory, compare the two committed receipts without executing queries.

```sh
python3 ../compare_trials.py ../shared-bound-filter-terms .
```

With the original worker receipt directory, add `--workers PATH` to check
the input identities, output digests, native reservations and no-fallback fields.
The [resource receipt](paired_resources.json) preserves these checks.
Sampled resident memory covers supervised processes together. A native grant
bounds tracked state. Neither quantity establishes a process memory cap.
There is no new CPU study, rival pass or ClickBench ranking here.
