# Where the retained changes helped and where time remains

[Control](../shared-inherited-match-checks/README.md) · [Current](../shared-grouped-dimension-contributions/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 832.354 | 499.427 | 2.513× | 2.556× | 3.061× | 3.061× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 872.783 | 354.448 | 1.653× | 1.764× | 4.450× | 6.215× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 731.339 | 301.777 | 1.716× | 1.601× | 3.374× | 3.482× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 457.016 | 264.924 | 2.621× | 2.320× | 4.164× | 4.164× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 375.635 | 216.953 | 1.951× | 1.899× | 4.993× | 4.993× |
| Wide scans | 4 | 0 | 4 | 204.993 | 351.594 | 146.601 | 2.399× | 1.551× | 9.766× | 9.766× |
| Top-K | 9 | 2 | 7 | 263.112 | 324.092 | 105.441 | 1.509× | 1.504× | 3.530× | 3.530× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 125.156 | 92.337 | 3.813× | 3.813× | 3.832× | 3.832× |
| Sets | 2 | 0 | 2 | 36.130 | 52.073 | 15.943 | 1.429× | 1.432× | 1.526× | 1.526× |
| Windows | 1 | 0 | 1 | 4.359 | 12.591 | 8.232 | 2.888× | 2.888× | 2.888× | 2.888× |
| All common | 109 | 13 | 96 | 2293.637 | 4134.633 | 2006.082 | 1.903× | 1.989× | 4.164× | 9.766× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1380.615 | 829.975 | 2.700× | 2.386× | 4.164× | 6.215× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 852.116 | 357.937 | 1.659× | 1.899× | 3.530× | 4.585× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 575.010 | 254.844 | 1.748× | 1.654× | 3.482× | 3.482× |
| Projection & width | 12 | 2 | 10 | 395.566 | 518.110 | 167.005 | 1.476× | 1.436× | 9.766× | 9.766× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 263.304 | 163.292 | 2.567× | 2.888× | 4.993× | 4.993× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 221.315 | 130.918 | 2.478× | 2.733× | 3.774× | 3.774× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 324.163 | 102.113 | 1.178× | 1.287× | 2.428× | 2.428× |
| All common | 109 | 13 | 96 | 2293.637 | 4134.633 | 2006.082 | 1.903× | 1.989× | 4.164× | 9.766× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 10 | 70 | 1470.306 | 2429.855 | 1073.994 | 1.821× | 1.654× | 4.016× | 9.766× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1380.615 | 829.975 | 2.700× | 2.386× | 4.164× | 6.215× |
| Constrained | 8 | 3 | 5 | 272.691 | 324.163 | 102.113 | 1.178× | 1.287× | 2.428× | 2.428× |
| All common | 109 | 13 | 96 | 2293.637 | 4134.633 | 2006.082 | 1.903× | 1.989× | 4.164× | 9.766× |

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
| Later | 105 | 43 | 62 | 3876.587 | 3859.164 | 28.091 | 1.002× | 1.001× | 1.023× | 1.520× |
| First | 6 | 2 | 4 | 530.399 | 535.310 | 5.182 | 1.012× | 1.004× | 1.044× | 1.044× |
| All Parquet | 111 | 45 | 66 | 4406.987 | 4394.474 | 33.273 | 1.002× | 1.001× | 1.028× | 1.520× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 70 | 41 | 3866.994 | 3882.535 | 71.840 | 0.997× | 0.994× | 1.089× | 1.101× |
| Direct Vortex | 111 | 61 | 50 | 7446.908 | 7368.918 | 44.784 | 0.996× | 0.998× | 1.040× | 1.125× |
| ORC | 111 | 62 | 49 | 5852.330 | 5782.569 | 33.605 | 0.991× | 0.998× | 1.026× | 1.075× |
| Parquet | 111 | 45 | 66 | 4406.987 | 4394.474 | 33.273 | 1.002× | 1.001× | 1.028× | 1.520× |
| All inputs | 444 | 238 | 206 | 21573.219 | 21428.495 | 183.502 | 0.997× | 0.998× | 1.040× | 1.520× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 71 | 40 | 3479.303 | 3473.831 | 52.157 | 0.994× | 0.994× | 1.085× | 1.101× |
| Direct Vortex | 111 | 62 | 49 | 6922.997 | 6842.574 | 40.059 | 0.996× | 0.997× | 1.043× | 1.129× |
| Parquet | 111 | 46 | 65 | 4008.104 | 3991.193 | 28.672 | 1.002× | 1.002× | 1.031× | 1.517× |
| ORC | 111 | 61 | 50 | 5465.513 | 5390.480 | 28.217 | 0.992× | 0.997× | 1.028× | 1.078× |
| All inputs | 444 | 240 | 204 | 19875.918 | 19698.078 | 149.104 | 0.996× | 0.998× | 1.041× | 1.517× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 24 | 10 | 14 | 836.856 | 812.939 | 13.202 | 0.998× | 1.001× | 1.021× | 1.520× |
| TPC-H | 22 | 8 | 14 | 1603.551 | 1605.624 | 5.267 | 1.003× | 1.002× | 1.011× | 1.036× |
| Grouping | 25 | 10 | 15 | 794.288 | 797.054 | 5.117 | 1.002× | 1.001× | 1.023× | 1.025× |
| Lookups | 9 | 3 | 6 | 234.429 | 237.838 | 3.766 | 1.007× | 1.004× | 1.044× | 1.044× |
| Top-K | 9 | 6 | 3 | 323.860 | 324.092 | 1.918 | 0.999× | 0.992× | 1.017× | 1.017× |
| Wide scans | 4 | 1 | 3 | 350.177 | 351.594 | 1.524 | 1.002× | 1.001× | 1.008× | 1.008× |
| Filters | 10 | 4 | 6 | 137.163 | 137.797 | 1.273 | 1.006× | 1.006× | 1.031× | 1.031× |
| Distinct | 5 | 2 | 3 | 62.437 | 62.873 | 0.680 | 1.007× | 1.004× | 1.033× | 1.033× |
| Sets | 2 | 0 | 2 | 51.548 | 52.073 | 0.525 | 1.011× | 1.011× | 1.013× | 1.013× |
| Windows | 1 | 1 | 0 | 12.677 | 12.591 | 0.000 | 0.993× | 0.993× | 0.993× | 0.993× |
| All Parquet | 111 | 45 | 66 | 4406.987 | 4394.474 | 33.273 | 1.002× | 1.001× | 1.028× | 1.520× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 24 | 10 | 14 | 817.729 | 793.224 | 12.596 | 0.998× | 1.000× | 1.022× | 1.517× |
| TPC-H | 22 | 9 | 13 | 1523.943 | 1526.390 | 5.542 | 1.003× | 1.001× | 1.011× | 1.037× |
| Grouping | 25 | 10 | 15 | 725.266 | 726.544 | 3.662 | 1.001× | 1.001× | 1.019× | 1.023× |
| Wide scans | 4 | 0 | 4 | 296.659 | 298.524 | 1.865 | 1.011× | 1.005× | 1.031× | 1.031× |
| Top-K | 9 | 6 | 3 | 315.829 | 316.027 | 1.862 | 0.999× | 0.993× | 1.016× | 1.016× |
| Filters | 10 | 5 | 5 | 129.478 | 130.156 | 1.307 | 1.004× | 1.002× | 1.032× | 1.032× |
| Lookups | 9 | 3 | 6 | 78.235 | 78.583 | 0.723 | 1.010× | 1.008× | 1.051× | 1.051× |
| Distinct | 5 | 2 | 3 | 58.978 | 59.408 | 0.665 | 1.007× | 1.004× | 1.032× | 1.032× |
| Sets | 2 | 0 | 2 | 50.047 | 50.496 | 0.449 | 1.009× | 1.009× | 1.012× | 1.012× |
| Windows | 1 | 1 | 0 | 11.940 | 11.841 | 0.000 | 0.992× | 0.992× | 0.992× | 0.992× |
| All Parquet | 111 | 46 | 65 | 4008.104 | 3991.193 | 28.672 | 1.002× | 1.002× | 1.031× | 1.517× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| skew | 2048 | `attribute_filter` | 9.272 | +8.786 |
| uniform | 2048 | `point_lookup` | 2.885 | -0.194 |
| uniform | 256 | `high_group` | 1.825 | +0.341 |
| wide | 2048 | `scan_32` | 1.374 | +1.370 |
| tpch | 2048 | `q22` | 1.246 | +1.233 |
| uniform | 2048 | `text_search` | 0.914 | +0.914 |
| skew | 2048 | `inner_1000000` | 0.870 | +0.821 |
| uniform | 2048 | `text_int` | 0.814 | +0.801 |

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
