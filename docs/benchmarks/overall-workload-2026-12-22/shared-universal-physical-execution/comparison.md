# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-universal-physical-execution/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 835.066 | 502.139 | 2.479× | 2.501× | 3.092× | 3.092× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 919.892 | 391.632 | 1.722× | 1.764× | 4.619× | 6.577× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 786.036 | 356.305 | 1.885× | 1.721× | 3.564× | 3.621× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 475.578 | 283.486 | 2.768× | 2.422× | 5.069× | 5.069× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 419.429 | 260.747 | 2.147× | 1.909× | 4.853× | 4.853× |
| Top-K | 9 | 2 | 7 | 263.112 | 335.101 | 115.419 | 1.569× | 1.542× | 3.594× | 3.594× |
| Wide scans | 4 | 0 | 4 | 204.993 | 315.966 | 110.973 | 2.351× | 1.598× | 11.548× | 11.548× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 125.544 | 92.725 | 3.827× | 3.827× | 3.866× | 3.866× |
| Sets | 2 | 0 | 2 | 36.130 | 51.964 | 15.833 | 1.425× | 1.429× | 1.531× | 1.531× |
| Windows | 1 | 0 | 1 | 4.359 | 12.841 | 8.482 | 2.946× | 2.946× | 2.946× | 2.946× |
| All common | 109 | 12 | 97 | 2293.637 | 4277.418 | 2137.741 | 2.006× | 2.127× | 4.619× | 11.548× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1415.306 | 864.666 | 2.792× | 2.501× | 5.069× | 6.577× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 910.623 | 414.131 | 1.755× | 1.897× | 3.621× | 4.773× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 604.507 | 284.171 | 1.866× | 1.725× | 3.487× | 3.487× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 273.381 | 173.369 | 2.684× | 2.946× | 4.853× | 4.853× |
| Projection & width | 12 | 2 | 10 | 395.566 | 492.669 | 140.532 | 1.584× | 1.459× | 11.548× | 11.548× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 221.051 | 130.653 | 2.525× | 2.540× | 3.772× | 3.772× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 359.881 | 130.218 | 1.281× | 1.379× | 2.964× | 2.964× |
| All common | 109 | 12 | 97 | 2293.637 | 4277.418 | 2137.741 | 2.006× | 2.127× | 4.619× | 11.548× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 9 | 71 | 1470.306 | 2502.231 | 1142.857 | 1.923× | 1.896× | 4.421× | 11.548× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1415.306 | 864.666 | 2.792× | 2.501× | 5.069× | 6.577× |
| Constrained | 8 | 3 | 5 | 272.691 | 359.881 | 130.218 | 1.281× | 1.379× | 2.964× | 2.964× |
| All common | 109 | 12 | 97 | 2293.637 | 4277.418 | 2137.741 | 2.006× | 2.127× | 4.619× | 11.548× |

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
| Later | 105 | 14 | 91 | 3811.602 | 3941.589 | 189.130 | 1.065× | 1.037× | 1.242× | 1.842× |
| First | 6 | 0 | 6 | 530.061 | 615.055 | 84.994 | 1.180× | 1.202× | 1.285× | 1.285× |
| All Parquet | 111 | 14 | 97 | 4341.663 | 4556.643 | 274.123 | 1.071× | 1.039× | 1.256× | 1.842× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 19 | 92 | 3787.801 | 4453.151 | 672.878 | 1.134× | 1.040× | 1.721× | 3.048× |
| Direct Vortex | 111 | 23 | 88 | 7437.812 | 7927.550 | 536.826 | 1.064× | 1.022× | 1.353× | 1.754× |
| ORC | 111 | 20 | 91 | 5742.514 | 6040.271 | 306.647 | 1.062× | 1.030× | 1.217× | 2.856× |
| Parquet | 111 | 14 | 97 | 4341.663 | 4556.643 | 274.123 | 1.071× | 1.039× | 1.256× | 1.842× |
| All inputs | 444 | 76 | 368 | 21309.789 | 22977.615 | 1790.475 | 1.082× | 1.032× | 1.340× | 3.048× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 22 | 89 | 3400.636 | 3951.939 | 559.648 | 1.161× | 1.035× | 2.884× | 4.380× |
| Direct Vortex | 111 | 31 | 80 | 6920.638 | 7276.182 | 410.321 | 1.058× | 1.015× | 1.413× | 1.875× |
| ORC | 111 | 24 | 87 | 5356.318 | 5526.531 | 183.811 | 1.049× | 1.019× | 1.159× | 4.189× |
| Parquet | 111 | 16 | 95 | 3943.040 | 4044.075 | 165.285 | 1.051× | 1.029× | 1.225× | 2.310× |
| All inputs | 444 | 93 | 351 | 19620.632 | 20798.728 | 1319.065 | 1.079× | 1.025× | 1.355× | 4.380× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1584.897 | 1659.671 | 78.603 | 1.052× | 1.038× | 1.150× | 1.225× |
| Joins | 24 | 2 | 22 | 797.415 | 857.380 | 61.145 | 1.104× | 1.077× | 1.318× | 1.429× |
| Grouping | 25 | 2 | 23 | 791.651 | 841.932 | 50.739 | 1.060× | 1.024× | 1.204× | 1.212× |
| Lookups | 9 | 0 | 9 | 234.348 | 277.951 | 43.603 | 1.180× | 1.069× | 1.842× | 1.842× |
| Wide scans | 4 | 2 | 2 | 352.007 | 315.966 | 16.873 | 0.984× | 1.006× | 1.242× | 1.242× |
| Top-K | 9 | 1 | 8 | 321.553 | 335.101 | 13.773 | 1.048× | 1.024× | 1.189× | 1.189× |
| Filters | 10 | 2 | 8 | 134.854 | 141.478 | 6.761 | 1.070× | 1.040× | 1.259× | 1.259× |
| Distinct | 5 | 2 | 3 | 61.380 | 62.359 | 1.342 | 1.017× | 1.021× | 1.047× | 1.047× |
| Sets | 2 | 1 | 1 | 51.092 | 51.964 | 0.909 | 1.014× | 1.015× | 1.031× | 1.031× |
| Windows | 1 | 0 | 1 | 12.466 | 12.841 | 0.376 | 1.030× | 1.030× | 1.030× | 1.030× |
| All Parquet | 111 | 14 | 97 | 4341.663 | 4556.643 | 274.123 | 1.071× | 1.039× | 1.256× | 1.842× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1506.967 | 1560.674 | 57.619 | 1.043× | 1.038× | 1.137× | 1.157× |
| Grouping | 25 | 2 | 23 | 720.451 | 758.140 | 38.205 | 1.060× | 1.025× | 1.194× | 1.209× |
| Joins | 24 | 3 | 21 | 778.502 | 802.900 | 26.993 | 1.039× | 1.019× | 1.088× | 1.466× |
| Lookups | 9 | 0 | 9 | 77.309 | 92.309 | 15.000 | 1.225× | 1.082× | 2.310× | 2.310× |
| Top-K | 9 | 1 | 8 | 313.676 | 326.767 | 13.326 | 1.047× | 1.022× | 1.194× | 1.194× |
| Filters | 10 | 2 | 8 | 127.425 | 133.254 | 5.981 | 1.061× | 1.035× | 1.225× | 1.225× |
| Wide scans | 4 | 3 | 1 | 299.402 | 248.886 | 5.821 | 0.828× | 0.793× | 1.248× | 1.248× |
| Distinct | 5 | 2 | 3 | 57.969 | 58.679 | 1.127 | 1.013× | 1.017× | 1.047× | 1.047× |
| Sets | 2 | 1 | 1 | 49.592 | 50.383 | 0.878 | 1.013× | 1.013× | 1.031× | 1.031× |
| Windows | 1 | 0 | 1 | 11.746 | 12.082 | 0.336 | 1.029× | 1.029× | 1.029× | 1.029× |
| All Parquet | 111 | 16 | 95 | 3943.040 | 4044.075 | 165.285 | 1.051× | 1.029× | 1.225× | 2.310× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 21.828 | +6.374 |
| skew | 2048 | `point_lookup` | 17.158 | +3.114 |
| uniform | 256 | `high_group` | 16.016 | +4.205 |
| uniform | 2048 | `point_lookup` | 15.692 | +4.699 |
| wide | 2048 | `scan_1` | 10.946 | -3.259 |
| tpch | 2048 | `q18` | 6.821 | +6.805 |
| tpch | 2048 | `q02` | 6.617 | +2.108 |
| uniform | 256 | `inner_1m` | 6.303 | +3.133 |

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
