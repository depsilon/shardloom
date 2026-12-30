# Where the retained changes helped and where time remains

[Control](../shared-inherited-match-checks/README.md) · [Current](../shared-shared-grouped-match-products/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 867.123 | 534.197 | 2.561× | 2.522× | 3.188× | 3.188× |
| Grouping and DISTINCT | 30 | 9 | 21 | 638.792 | 890.285 | 368.445 | 1.685× | 1.784× | 4.507× | 6.442× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 747.739 | 318.008 | 1.749× | 1.646× | 3.482× | 3.539× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 467.935 | 275.843 | 2.680× | 2.399× | 4.237× | 4.237× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 379.326 | 220.644 | 1.980× | 1.904× | 5.086× | 5.086× |
| Wide scans | 4 | 0 | 4 | 204.993 | 359.479 | 154.486 | 2.450× | 1.581× | 9.964× | 9.964× |
| Top-K | 9 | 2 | 7 | 263.112 | 327.598 | 107.494 | 1.527× | 1.485× | 3.638× | 3.638× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 128.353 | 95.533 | 3.908× | 3.909× | 3.965× | 3.965× |
| Sets | 2 | 0 | 2 | 36.130 | 53.153 | 17.023 | 1.457× | 1.461× | 1.570× | 1.570× |
| Windows | 1 | 0 | 1 | 4.359 | 12.840 | 8.481 | 2.945× | 2.945× | 2.945× | 2.945× |
| All common | 109 | 11 | 98 | 2293.637 | 4233.831 | 2100.153 | 1.938× | 1.997× | 4.237× | 9.964× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1419.907 | 869.267 | 2.776× | 2.522× | 4.237× | 6.442× |
| Distribution sensitivity | 33 | 6 | 27 | 563.995 | 864.756 | 368.262 | 1.684× | 1.904× | 3.638× | 4.774× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 605.006 | 284.670 | 1.814× | 1.694× | 3.539× | 3.539× |
| Projection & width | 12 | 2 | 10 | 395.566 | 529.117 | 176.559 | 1.510× | 1.487× | 9.964× | 9.964× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 268.311 | 168.299 | 2.615× | 2.945× | 5.086× | 5.086× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 214.691 | 124.293 | 2.377× | 2.524× | 3.871× | 3.871× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 332.043 | 108.803 | 1.205× | 1.314× | 2.461× | 2.461× |
| All common | 109 | 11 | 98 | 2293.637 | 4233.831 | 2100.153 | 1.938× | 1.997× | 4.237× | 9.964× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 8 | 72 | 1470.306 | 2481.880 | 1122.083 | 1.849× | 1.694× | 4.141× | 9.964× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1419.907 | 869.267 | 2.776× | 2.522× | 4.237× | 6.442× |
| Constrained | 8 | 3 | 5 | 272.691 | 332.043 | 108.803 | 1.205× | 1.314× | 2.461× | 2.461× |
| All common | 109 | 11 | 98 | 2293.637 | 4233.831 | 2100.153 | 1.938× | 1.997× | 4.237× | 9.964× |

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
| Later | 105 | 11 | 94 | 3876.587 | 3956.092 | 94.046 | 1.020× | 1.022× | 1.048× | 1.176× |
| First | 6 | 0 | 6 | 530.399 | 547.639 | 17.240 | 1.029× | 1.029× | 1.048× | 1.048× |
| All Parquet | 111 | 11 | 100 | 4406.987 | 4503.731 | 111.285 | 1.021× | 1.022× | 1.048× | 1.176× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 16 | 95 | 3866.994 | 4186.796 | 330.817 | 1.063× | 1.038× | 1.205× | 1.302× |
| ORC | 111 | 19 | 92 | 5852.330 | 5934.601 | 112.036 | 1.016× | 1.018× | 1.049× | 1.100× |
| Parquet | 111 | 11 | 100 | 4406.987 | 4503.731 | 111.285 | 1.021× | 1.022× | 1.048× | 1.176× |
| Direct Vortex | 111 | 31 | 80 | 7446.908 | 7488.275 | 94.255 | 1.009× | 1.012× | 1.048× | 1.074× |
| All inputs | 444 | 77 | 367 | 21573.219 | 22113.403 | 648.393 | 1.027× | 1.020× | 1.135× | 1.302× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 21 | 90 | 3479.303 | 3761.030 | 293.621 | 1.058× | 1.035× | 1.204× | 1.303× |
| ORC | 111 | 21 | 90 | 5465.513 | 5530.934 | 95.991 | 1.016× | 1.017× | 1.049× | 1.161× |
| Parquet | 111 | 14 | 97 | 4008.104 | 4086.706 | 93.890 | 1.019× | 1.020× | 1.048× | 1.177× |
| Direct Vortex | 111 | 32 | 79 | 6922.997 | 6951.132 | 79.408 | 1.009× | 1.011× | 1.049× | 1.083× |
| All inputs | 444 | 88 | 356 | 19875.918 | 20329.802 | 562.910 | 1.025× | 1.017× | 1.142× | 1.303× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1603.551 | 1653.938 | 51.153 | 1.032× | 1.027× | 1.048× | 1.176× |
| Grouping | 25 | 2 | 23 | 794.288 | 813.150 | 18.941 | 1.022× | 1.022× | 1.041× | 1.049× |
| Joins | 24 | 4 | 20 | 836.856 | 840.672 | 16.617 | 1.012× | 1.018× | 1.040× | 1.048× |
| Wide scans | 4 | 0 | 4 | 350.177 | 359.479 | 9.302 | 1.023× | 1.023× | 1.030× | 1.030× |
| Lookups | 9 | 1 | 8 | 234.429 | 239.213 | 5.203 | 1.022× | 1.020× | 1.051× | 1.051× |
| Top-K | 9 | 2 | 7 | 323.860 | 327.598 | 3.976 | 1.012× | 1.017× | 1.028× | 1.028× |
| Filters | 10 | 1 | 9 | 137.163 | 140.114 | 3.187 | 1.021× | 1.022× | 1.051× | 1.051× |
| Sets | 2 | 0 | 2 | 51.548 | 53.153 | 1.605 | 1.030× | 1.030× | 1.037× | 1.037× |
| Distinct | 5 | 0 | 5 | 62.437 | 63.575 | 1.138 | 1.018× | 1.011× | 1.043× | 1.043× |
| Windows | 1 | 0 | 1 | 12.677 | 12.840 | 0.163 | 1.013× | 1.013× | 1.013× | 1.013× |
| All Parquet | 111 | 11 | 100 | 4406.987 | 4503.731 | 111.285 | 1.021× | 1.022× | 1.048× | 1.176× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1523.943 | 1567.782 | 44.687 | 1.030× | 1.026× | 1.048× | 1.177× |
| Joins | 24 | 4 | 20 | 817.729 | 820.135 | 15.476 | 1.011× | 1.016× | 1.039× | 1.048× |
| Grouping | 25 | 2 | 23 | 725.266 | 740.304 | 15.162 | 1.020× | 1.020× | 1.039× | 1.048× |
| Wide scans | 4 | 0 | 4 | 296.659 | 305.128 | 8.469 | 1.027× | 1.029× | 1.035× | 1.035× |
| Top-K | 9 | 3 | 6 | 315.829 | 319.118 | 3.703 | 1.010× | 1.016× | 1.028× | 1.028× |
| Filters | 10 | 1 | 9 | 129.478 | 132.100 | 2.900 | 1.016× | 1.016× | 1.051× | 1.051× |
| Sets | 2 | 0 | 2 | 50.047 | 51.494 | 1.447 | 1.028× | 1.028× | 1.035× | 1.035× |
| Lookups | 9 | 2 | 7 | 78.235 | 78.702 | 1.007 | 1.018× | 1.019× | 1.058× | 1.058× |
| Distinct | 5 | 1 | 4 | 58.978 | 59.889 | 0.924 | 1.015× | 1.005× | 1.041× | 1.041× |
| Windows | 1 | 0 | 1 | 11.940 | 12.054 | 0.114 | 1.010× | 1.010× | 1.010× | 1.010× |
| All Parquet | 111 | 14 | 97 | 4008.104 | 4086.706 | 93.890 | 1.019× | 1.020× | 1.048× | 1.177× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q19` | 10.551 | +10.396 |
| tpch | 2048 | `q01` | 9.145 | +4.636 |
| wide | 2048 | `scan_32` | 5.377 | +5.368 |
| tpch | 2048 | `q09` | 4.019 | +3.894 |
| uniform | 256 | `wide_join_count` | 3.090 | +3.091 |
| tpch | 2048 | `q13` | 3.064 | +3.029 |
| uniform | 256 | `high_group` | 2.870 | +0.506 |
| tpch | 2048 | `q03` | 2.605 | +2.512 |

## Reproduce

From this directory, compare the two committed receipts without executing queries.

```sh
python3 ../compare_trials.py ../shared-inherited-match-checks .
```

With the original worker receipt directory, add `--workers PATH` to check
the input identities, output digests, native reservations and no-fallback fields.
The [resource receipt](paired_resources.json) preserves these checks.
Sampled resident memory covers supervised processes together. A native grant
bounds tracked state. Neither quantity establishes a process memory cap.
There is no new CPU study, rival pass or ClickBench ranking here.
