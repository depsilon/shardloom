# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-mixed-column-coverage/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 986.718 | 653.792 | 2.927× | 2.824× | 3.509× | 3.509× |
| Grouping and DISTINCT | 30 | 5 | 25 | 638.792 | 1016.471 | 461.699 | 1.968× | 2.378× | 4.864× | 6.494× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 849.807 | 420.076 | 2.095× | 1.986× | 3.821× | 4.451× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 530.416 | 338.324 | 3.060× | 2.990× | 4.631× | 4.631× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 493.995 | 335.313 | 2.934× | 2.804× | 7.493× | 7.493× |
| Wide scans | 4 | 0 | 4 | 204.993 | 417.932 | 212.939 | 2.996× | 1.986× | 12.444× | 12.444× |
| Top-K | 9 | 2 | 7 | 263.112 | 389.922 | 145.917 | 1.810× | 1.790× | 3.876× | 3.876× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 137.207 | 104.387 | 4.181× | 4.181× | 4.199× | 4.199× |
| Sets | 2 | 0 | 2 | 36.130 | 59.990 | 23.860 | 1.652× | 1.653× | 1.727× | 1.727× |
| Windows | 1 | 0 | 1 | 4.359 | 16.797 | 12.438 | 3.853× | 3.853× | 3.853× | 3.853× |
| All common | 109 | 7 | 102 | 2293.637 | 4899.255 | 2708.745 | 2.366× | 2.617× | 4.864× | 12.444× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1625.392 | 1074.753 | 3.172× | 3.157× | 4.631× | 6.494× |
| Distribution sensitivity | 33 | 3 | 30 | 563.995 | 1033.234 | 512.680 | 2.149× | 2.196× | 5.944× | 7.493× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 652.388 | 332.053 | 2.039× | 2.012× | 3.821× | 3.821× |
| Projection & width | 12 | 2 | 10 | 395.566 | 641.971 | 265.512 | 2.123× | 1.919× | 12.444× | 12.444× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 313.319 | 213.307 | 3.157× | 3.853× | 5.233× | 5.233× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 255.756 | 165.358 | 2.958× | 2.721× | 4.804× | 4.804× |
| Constrained memory | 8 | 2 | 6 | 272.691 | 377.194 | 145.082 | 1.387× | 1.593× | 2.991× | 2.991× |
| All common | 109 | 7 | 102 | 2293.637 | 4899.255 | 2708.745 | 2.366× | 2.617× | 4.864× | 12.444× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 5 | 75 | 1470.306 | 2896.669 | 1488.910 | 2.310× | 2.370× | 4.864× | 12.444× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1625.392 | 1074.753 | 3.172× | 3.157× | 4.631× | 6.494× |
| Constrained | 8 | 2 | 6 | 272.691 | 377.194 | 145.082 | 1.387× | 1.593× | 2.991× | 2.991× |
| All common | 109 | 7 | 102 | 2293.637 | 4899.255 | 2708.745 | 2.366× | 2.617× | 4.864× | 12.444× |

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
| Later | 105 | 0 | 105 | 3811.602 | 4551.661 | 740.060 | 1.262× | 1.189× | 1.667× | 3.858× |
| First | 6 | 0 | 6 | 530.061 | 637.243 | 107.182 | 1.242× | 1.256× | 1.330× | 1.330× |
| All Parquet | 111 | 0 | 111 | 4341.663 | 5188.904 | 847.241 | 1.261× | 1.203× | 1.667× | 3.858× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 0 | 111 | 3787.801 | 7697.728 | 3909.927 | 2.169× | 2.046× | 4.596× | 8.104× |
| Parquet | 111 | 0 | 111 | 4341.663 | 5188.904 | 847.241 | 1.261× | 1.203× | 1.667× | 3.858× |
| Direct Vortex | 111 | 31 | 80 | 7437.812 | 8089.954 | 692.703 | 1.075× | 1.030× | 1.353× | 1.854× |
| ORC | 111 | 4 | 107 | 5742.514 | 6341.325 | 602.441 | 1.169× | 1.108× | 1.433× | 5.704× |
| All inputs | 444 | 35 | 409 | 21309.789 | 27317.912 | 6052.312 | 1.362× | 1.172× | 3.130× | 8.104× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 0 | 111 | 3400.636 | 7065.641 | 3665.005 | 2.215× | 2.042× | 4.786× | 8.520× |
| Parquet | 111 | 0 | 111 | 3943.040 | 4493.514 | 550.474 | 1.178× | 1.144× | 1.557× | 1.849× |
| Direct Vortex | 111 | 38 | 73 | 6920.638 | 7413.739 | 540.794 | 1.066× | 1.019× | 1.377× | 1.991× |
| ORC | 111 | 4 | 107 | 5356.318 | 5687.916 | 336.433 | 1.076× | 1.059× | 1.215× | 1.547× |
| All inputs | 444 | 42 | 402 | 19620.632 | 24660.809 | 5092.705 | 1.316× | 1.112× | 3.123× | 8.520× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 0 | 22 | 1584.897 | 1873.610 | 288.712 | 1.189× | 1.163× | 1.347× | 1.667× |
| Grouping | 25 | 0 | 25 | 791.651 | 926.420 | 134.769 | 1.189× | 1.148× | 1.549× | 1.581× |
| Joins | 24 | 0 | 24 | 797.415 | 928.586 | 131.171 | 1.227× | 1.152× | 1.568× | 1.697× |
| Lookups | 9 | 0 | 9 | 234.348 | 320.656 | 86.308 | 1.584× | 1.484× | 2.587× | 2.587× |
| Top-K | 9 | 0 | 9 | 321.553 | 389.922 | 68.369 | 1.209× | 1.206× | 1.404× | 1.404× |
| Wide scans | 4 | 0 | 4 | 352.007 | 417.932 | 65.925 | 1.254× | 1.243× | 1.434× | 1.434× |
| Filters | 10 | 0 | 10 | 134.854 | 173.340 | 38.485 | 1.486× | 1.278× | 3.858× | 3.858× |
| Distinct | 5 | 0 | 5 | 61.380 | 81.652 | 20.272 | 1.325× | 1.454× | 1.513× | 1.513× |
| Sets | 2 | 0 | 2 | 51.092 | 59.990 | 8.898 | 1.176× | 1.176× | 1.189× | 1.189× |
| Windows | 1 | 0 | 1 | 12.466 | 16.797 | 4.331 | 1.347× | 1.347× | 1.347× | 1.347× |
| All Parquet | 111 | 0 | 111 | 4341.663 | 5188.904 | 847.241 | 1.261× | 1.203× | 1.667× | 3.858× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 0 | 22 | 1506.967 | 1730.744 | 223.777 | 1.152× | 1.125× | 1.335× | 1.619× |
| Joins | 24 | 0 | 24 | 778.502 | 858.734 | 80.232 | 1.133× | 1.109× | 1.286× | 1.301× |
| Grouping | 25 | 0 | 25 | 720.451 | 797.182 | 76.730 | 1.123× | 1.116× | 1.279× | 1.283× |
| Top-K | 9 | 0 | 9 | 313.676 | 368.529 | 54.853 | 1.172× | 1.194× | 1.299× | 1.299× |
| Wide scans | 4 | 0 | 4 | 299.402 | 342.481 | 43.078 | 1.185× | 1.184× | 1.280× | 1.280× |
| Lookups | 9 | 0 | 9 | 77.309 | 109.107 | 31.798 | 1.463× | 1.397× | 1.726× | 1.726× |
| Filters | 10 | 0 | 10 | 127.425 | 150.242 | 22.817 | 1.302× | 1.234× | 1.849× | 1.849× |
| Distinct | 5 | 0 | 5 | 57.969 | 66.181 | 8.212 | 1.140× | 1.107× | 1.257× | 1.257× |
| Sets | 2 | 0 | 2 | 49.592 | 57.609 | 8.017 | 1.163× | 1.163× | 1.174× | 1.174× |
| Windows | 1 | 0 | 1 | 11.746 | 12.705 | 0.959 | 1.082× | 1.082× | 1.082× | 1.082× |
| All Parquet | 111 | 0 | 111 | 3943.040 | 4493.514 | 550.474 | 1.178× | 1.144× | 1.557× | 1.849× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q19` | 38.678 | +35.122 |
| tpch | 2048 | `q08` | 29.661 | +28.082 |
| tpch | 2048 | `q01` | 25.681 | +9.753 |
| wide | 2048 | `scan_32` | 21.338 | +17.927 |
| wide | 2048 | `scan_16` | 17.747 | +17.224 |
| tpch | 2048 | `q07` | 16.875 | +11.961 |
| uniform | 256 | `high_group` | 16.854 | +3.980 |
| tpch | 2048 | `q10` | 16.669 | +15.734 |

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
