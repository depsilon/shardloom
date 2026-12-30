# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-touched-decimal-groups/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 820.685 | 487.759 | 2.416× | 2.394× | 3.058× | 3.058× |
| Grouping and DISTINCT | 30 | 9 | 21 | 638.792 | 879.641 | 357.968 | 1.670× | 1.791× | 4.462× | 6.267× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 738.549 | 308.818 | 1.739× | 1.603× | 3.386× | 3.457× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 446.309 | 254.217 | 2.588× | 2.283× | 4.151× | 4.151× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 376.830 | 218.148 | 1.966× | 1.913× | 5.010× | 5.010× |
| Wide scans | 4 | 0 | 4 | 204.993 | 357.062 | 152.069 | 2.438× | 1.580× | 9.912× | 9.912× |
| Top-K | 9 | 2 | 7 | 263.112 | 326.526 | 106.842 | 1.523× | 1.500× | 3.601× | 3.601× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 124.226 | 91.406 | 3.784× | 3.784× | 3.811× | 3.811× |
| Sets | 2 | 0 | 2 | 36.130 | 52.348 | 16.218 | 1.437× | 1.440× | 1.531× | 1.531× |
| Windows | 1 | 0 | 1 | 4.359 | 12.535 | 8.176 | 2.876× | 2.876× | 2.876× | 2.876× |
| All common | 109 | 11 | 98 | 2293.637 | 4134.712 | 2001.620 | 1.909× | 1.991× | 4.151× | 9.912× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1368.356 | 817.716 | 2.682× | 2.394× | 4.151× | 6.267× |
| Distribution sensitivity | 33 | 6 | 27 | 563.995 | 859.659 | 362.220 | 1.676× | 1.913× | 3.601× | 4.578× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 579.541 | 259.205 | 1.771× | 1.707× | 3.457× | 3.457× |
| Projection & width | 12 | 2 | 10 | 395.566 | 526.182 | 174.043 | 1.497× | 1.453× | 9.912× | 9.912× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 265.058 | 165.046 | 2.590× | 2.876× | 5.010× | 5.010× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 213.690 | 123.292 | 2.377× | 2.505× | 3.807× | 3.807× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 322.226 | 100.098 | 1.178× | 1.301× | 2.358× | 2.358× |
| All common | 109 | 11 | 98 | 2293.637 | 4134.712 | 2001.620 | 1.909× | 1.991× | 4.151× | 9.912× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 8 | 72 | 1470.306 | 2444.130 | 1083.807 | 1.832× | 1.707× | 4.030× | 9.912× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1368.356 | 817.716 | 2.682× | 2.394× | 4.151× | 6.267× |
| Constrained | 8 | 3 | 5 | 272.691 | 322.226 | 100.098 | 1.178× | 1.301× | 2.358× | 2.358× |
| All common | 109 | 11 | 98 | 2293.637 | 4134.712 | 2001.620 | 1.909× | 1.991× | 4.151× | 9.912× |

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
| Later | 105 | 7 | 98 | 3811.602 | 3861.455 | 63.357 | 1.020× | 1.020× | 1.052× | 1.071× |
| First | 6 | 2 | 4 | 530.061 | 535.708 | 8.819 | 1.007× | 1.021× | 1.025× | 1.025× |
| All Parquet | 111 | 9 | 102 | 4341.663 | 4397.163 | 72.176 | 1.019× | 1.020× | 1.052× | 1.071× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 16 | 95 | 3787.801 | 3880.711 | 110.529 | 1.025× | 1.019× | 1.092× | 1.225× |
| ORC | 111 | 27 | 84 | 5742.514 | 5802.310 | 82.161 | 1.012× | 1.010× | 1.053× | 1.081× |
| Direct Vortex | 111 | 47 | 64 | 7437.812 | 7410.089 | 77.992 | 1.003× | 1.004× | 1.042× | 1.241× |
| Parquet | 111 | 9 | 102 | 4341.663 | 4397.163 | 72.176 | 1.019× | 1.020× | 1.052× | 1.071× |
| All inputs | 444 | 99 | 345 | 21309.789 | 21490.274 | 342.857 | 1.015× | 1.014× | 1.055× | 1.241× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 19 | 92 | 3400.636 | 3482.829 | 102.109 | 1.025× | 1.021× | 1.092× | 1.228× |
| ORC | 111 | 31 | 80 | 5356.318 | 5408.533 | 75.215 | 1.011× | 1.008× | 1.041× | 1.078× |
| Direct Vortex | 111 | 55 | 56 | 6920.638 | 6881.152 | 67.034 | 1.001× | 1.000× | 1.037× | 1.244× |
| Parquet | 111 | 8 | 103 | 3943.040 | 3994.989 | 65.791 | 1.020× | 1.019× | 1.052× | 1.078× |
| All inputs | 444 | 113 | 331 | 19620.632 | 19767.503 | 310.149 | 1.014× | 1.013× | 1.056× | 1.244× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 4 | 18 | 1584.897 | 1595.889 | 22.773 | 1.009× | 1.010× | 1.034× | 1.071× |
| Grouping | 25 | 1 | 24 | 791.651 | 803.406 | 14.432 | 1.022× | 1.022× | 1.052× | 1.071× |
| Joins | 24 | 2 | 22 | 797.415 | 809.504 | 13.806 | 1.020× | 1.019× | 1.045× | 1.052× |
| Wide scans | 4 | 0 | 4 | 352.007 | 357.062 | 5.055 | 1.020× | 1.017× | 1.038× | 1.038× |
| Top-K | 9 | 0 | 9 | 321.553 | 326.526 | 4.974 | 1.017× | 1.020× | 1.033× | 1.033× |
| Filters | 10 | 0 | 10 | 134.854 | 139.310 | 4.456 | 1.034× | 1.036× | 1.062× | 1.062× |
| Lookups | 9 | 1 | 8 | 234.348 | 237.520 | 3.666 | 1.017× | 1.021× | 1.026× | 1.026× |
| Distinct | 5 | 1 | 4 | 61.380 | 63.063 | 1.688 | 1.028× | 1.036× | 1.053× | 1.053× |
| Sets | 2 | 0 | 2 | 51.092 | 52.348 | 1.256 | 1.023× | 1.023× | 1.031× | 1.031× |
| Windows | 1 | 0 | 1 | 12.466 | 12.535 | 0.070 | 1.006× | 1.006× | 1.006× | 1.006× |
| All Parquet | 111 | 9 | 102 | 4341.663 | 4397.163 | 72.176 | 1.019× | 1.020× | 1.052× | 1.071× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 4 | 18 | 1506.967 | 1515.892 | 20.830 | 1.008× | 1.010× | 1.035× | 1.072× |
| Grouping | 25 | 0 | 25 | 720.451 | 734.502 | 14.051 | 1.024× | 1.021× | 1.052× | 1.078× |
| Joins | 24 | 2 | 22 | 778.502 | 790.085 | 13.412 | 1.020× | 1.019× | 1.050× | 1.054× |
| Top-K | 9 | 0 | 9 | 313.676 | 318.425 | 4.748 | 1.017× | 1.021× | 1.031× | 1.031× |
| Filters | 10 | 0 | 10 | 127.425 | 131.600 | 4.175 | 1.034× | 1.035× | 1.062× | 1.062× |
| Wide scans | 4 | 1 | 3 | 299.402 | 302.855 | 3.555 | 1.011× | 1.010× | 1.038× | 1.038× |
| Lookups | 9 | 0 | 9 | 77.309 | 79.327 | 2.019 | 1.025× | 1.025× | 1.049× | 1.049× |
| Distinct | 5 | 1 | 4 | 57.969 | 59.618 | 1.654 | 1.029× | 1.035× | 1.057× | 1.057× |
| Sets | 2 | 0 | 2 | 49.592 | 50.853 | 1.261 | 1.024× | 1.024× | 1.032× | 1.032× |
| Windows | 1 | 0 | 1 | 11.746 | 11.833 | 0.087 | 1.007× | 1.007× | 1.007× | 1.007× |
| All Parquet | 111 | 8 | 103 | 3943.040 | 3994.989 | 65.791 | 1.020× | 1.019× | 1.052× | 1.078× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 4.997 | +3.554 |
| tpch | 2048 | `q21` | 2.666 | +2.662 |
| tpch | 2048 | `q22` | 2.366 | +2.332 |
| wide | 2048 | `scan_32` | 1.999 | +1.897 |
| tpch | 2048 | `q19` | 1.771 | +1.732 |
| uniform | 2048 | `inner_100000` | 1.709 | +1.696 |
| uniform | 256 | `inner_1m` | 1.550 | +1.477 |
| tpch | 2048 | `q17` | 1.485 | +1.458 |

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
