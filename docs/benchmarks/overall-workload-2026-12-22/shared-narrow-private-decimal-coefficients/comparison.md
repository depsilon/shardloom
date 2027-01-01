# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-narrow-private-decimal-coefficients/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 836.524 | 503.598 | 2.463× | 2.384× | 3.083× | 3.083× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 875.887 | 356.843 | 1.659× | 1.733× | 4.387× | 6.314× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 739.153 | 309.602 | 1.739× | 1.612× | 3.411× | 3.484× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 464.128 | 272.035 | 2.652× | 2.355× | 4.179× | 4.179× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 379.343 | 220.661 | 1.974× | 1.931× | 4.900× | 4.900× |
| Wide scans | 4 | 0 | 4 | 204.993 | 353.662 | 148.669 | 2.416× | 1.574× | 9.735× | 9.735× |
| Top-K | 9 | 2 | 7 | 263.112 | 325.584 | 106.289 | 1.515× | 1.489× | 3.535× | 3.535× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 125.522 | 92.702 | 3.824× | 3.824× | 3.830× | 3.830× |
| Sets | 2 | 0 | 2 | 36.130 | 51.483 | 15.352 | 1.413× | 1.416× | 1.509× | 1.509× |
| Windows | 1 | 0 | 1 | 4.359 | 12.588 | 8.228 | 2.888× | 2.888× | 2.888× | 2.888× |
| All common | 109 | 13 | 96 | 2293.637 | 4163.874 | 2033.980 | 1.912× | 1.936× | 4.179× | 9.735× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1403.848 | 853.208 | 2.741× | 2.384× | 4.179× | 6.314× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 860.892 | 365.613 | 1.674× | 1.931× | 3.535× | 4.597× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 579.594 | 259.438 | 1.770× | 1.706× | 3.484× | 3.484× |
| Projection & width | 12 | 2 | 10 | 395.566 | 521.985 | 170.235 | 1.498× | 1.456× | 9.735× | 9.735× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 261.466 | 161.454 | 2.553× | 2.888× | 4.900× | 4.900× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 213.727 | 123.329 | 2.374× | 2.531× | 3.808× | 3.808× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 322.363 | 100.704 | 1.176× | 1.287× | 2.385× | 2.385× |
| All common | 109 | 13 | 96 | 2293.637 | 4163.874 | 2033.980 | 1.912× | 1.936× | 4.179× | 9.735× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 10 | 70 | 1470.306 | 2437.663 | 1080.068 | 1.827× | 1.706× | 4.030× | 9.735× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1403.848 | 853.208 | 2.741× | 2.384× | 4.179× | 6.314× |
| Constrained | 8 | 3 | 5 | 272.691 | 322.363 | 100.704 | 1.176× | 1.287× | 2.385× | 2.385× |
| All common | 109 | 13 | 96 | 2293.637 | 4163.874 | 2033.980 | 1.912× | 1.936× | 4.179× | 9.735× |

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
| Later | 105 | 7 | 98 | 3811.602 | 3888.083 | 79.051 | 1.022× | 1.019× | 1.048× | 1.091× |
| First | 6 | 1 | 5 | 530.061 | 543.354 | 15.155 | 1.018× | 1.020× | 1.046× | 1.046× |
| All Parquet | 111 | 8 | 103 | 4341.663 | 4431.437 | 94.206 | 1.022× | 1.019× | 1.048× | 1.091× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 8 | 103 | 4341.663 | 4431.437 | 94.206 | 1.022× | 1.019× | 1.048× | 1.091× |
| ORC | 111 | 31 | 80 | 5742.514 | 5805.098 | 78.627 | 1.009× | 1.008× | 1.044× | 1.086× |
| Direct Vortex | 111 | 63 | 48 | 7437.812 | 7370.238 | 53.072 | 0.995× | 0.996× | 1.032× | 1.046× |
| Arrow IPC | 111 | 53 | 58 | 3787.801 | 3796.993 | 37.106 | 0.999× | 1.002× | 1.034× | 1.129× |
| All inputs | 444 | 155 | 289 | 21309.789 | 21403.765 | 263.012 | 1.006× | 1.006× | 1.043× | 1.129× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 9 | 102 | 3943.040 | 4025.699 | 85.799 | 1.021× | 1.019× | 1.058× | 1.092× |
| ORC | 111 | 31 | 80 | 5356.318 | 5416.986 | 75.300 | 1.009× | 1.008× | 1.045× | 1.085× |
| Direct Vortex | 111 | 66 | 45 | 6920.638 | 6849.336 | 50.449 | 0.992× | 0.994× | 1.031× | 1.046× |
| Arrow IPC | 111 | 55 | 56 | 3400.636 | 3399.510 | 28.138 | 0.996× | 1.000× | 1.032× | 1.146× |
| All inputs | 444 | 161 | 283 | 19620.632 | 19691.531 | 239.686 | 1.005× | 1.005× | 1.044× | 1.146× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 0 | 22 | 1584.897 | 1636.350 | 51.453 | 1.031× | 1.029× | 1.065× | 1.091× |
| Joins | 24 | 1 | 23 | 797.415 | 809.929 | 13.740 | 1.020× | 1.020× | 1.041× | 1.043× |
| Grouping | 25 | 4 | 21 | 791.651 | 799.843 | 11.202 | 1.015× | 1.017× | 1.041× | 1.048× |
| Lookups | 9 | 1 | 8 | 234.348 | 240.081 | 5.761 | 1.027× | 1.029× | 1.057× | 1.057× |
| Filters | 10 | 0 | 10 | 134.854 | 139.262 | 4.407 | 1.033× | 1.037× | 1.048× | 1.048× |
| Top-K | 9 | 0 | 9 | 321.553 | 325.584 | 4.032 | 1.012× | 1.009× | 1.023× | 1.023× |
| Wide scans | 4 | 1 | 3 | 352.007 | 353.662 | 1.733 | 1.011× | 1.004× | 1.039× | 1.039× |
| Distinct | 5 | 0 | 5 | 61.380 | 62.655 | 1.275 | 1.020× | 1.013× | 1.040× | 1.040× |
| Sets | 2 | 1 | 1 | 51.092 | 51.483 | 0.482 | 1.006× | 1.006× | 1.016× | 1.016× |
| Windows | 1 | 0 | 1 | 12.466 | 12.588 | 0.122 | 1.010× | 1.010× | 1.010× | 1.010× |
| All Parquet | 111 | 8 | 103 | 4341.663 | 4431.437 | 94.206 | 1.022× | 1.019× | 1.048× | 1.091× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 0 | 22 | 1506.967 | 1556.004 | 49.038 | 1.031× | 1.030× | 1.066× | 1.092× |
| Joins | 24 | 1 | 23 | 778.502 | 790.456 | 13.234 | 1.020× | 1.020× | 1.041× | 1.041× |
| Grouping | 25 | 3 | 22 | 720.451 | 730.009 | 10.806 | 1.016× | 1.017× | 1.044× | 1.049× |
| Filters | 10 | 0 | 10 | 127.425 | 131.576 | 4.151 | 1.033× | 1.038× | 1.058× | 1.058× |
| Top-K | 9 | 0 | 9 | 313.676 | 317.454 | 3.778 | 1.011× | 1.009× | 1.021× | 1.021× |
| Lookups | 9 | 2 | 7 | 77.309 | 78.945 | 1.675 | 1.029× | 1.029× | 1.074× | 1.074× |
| Wide scans | 4 | 2 | 2 | 299.402 | 300.329 | 1.360 | 1.000× | 1.000× | 1.038× | 1.038× |
| Distinct | 5 | 0 | 5 | 57.969 | 59.176 | 1.207 | 1.021× | 1.016× | 1.041× | 1.041× |
| Sets | 2 | 1 | 1 | 49.592 | 49.901 | 0.451 | 1.004× | 1.005× | 1.016× | 1.016× |
| Windows | 1 | 0 | 1 | 11.746 | 11.848 | 0.101 | 1.009× | 1.009× | 1.009× | 1.009× |
| All Parquet | 111 | 9 | 102 | 3943.040 | 4025.699 | 85.799 | 1.021× | 1.019× | 1.058× | 1.092× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 9.966 | +8.287 |
| tpch | 2048 | `q19` | 5.303 | +5.243 |
| tpch | 2048 | `q21` | 5.063 | +5.026 |
| tpch | 2048 | `q18` | 4.033 | +4.033 |
| tpch | 2048 | `q07` | 3.110 | +3.001 |
| tpch | 2048 | `q14` | 2.923 | +2.875 |
| tpch | 2048 | `q08` | 2.797 | +2.723 |
| tpch | 2048 | `q17` | 2.773 | +2.770 |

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
