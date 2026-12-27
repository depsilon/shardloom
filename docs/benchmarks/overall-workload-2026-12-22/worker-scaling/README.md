# CPU scaling across the full workflow

On the December 26 Apple M5 run, automatic settings finished the 111
requests sooner on each input. They also consumed **29% to 50% more
process CPU time** than four workers. On Parquet, 22 requests took longer
and used more CPU, including 18 outside TPC-H. Three of 444 automatic
calls reached 90% of the ten-core allowance. That fraction measures busy
time, which can include work that did not help finish the request.

[1,332 requests](requests.csv) · [72 sessions](sessions.csv) ·
[120 family comparisons](families.csv) · [Identities](identity.json) ·
[Reproduction and offline checks](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/cpu/README.md)

## What extra workers bought

Speedups compare the same 111 SQL-through-Arrow calls with one worker.
Losses count requests that took longer **and** used more CPU at the larger
setting. The last two columns count calls averaging at least 90% of their
allowance. Metadata and short calls are included.

| Input | Four vs one | Auto vs one | Extra CPU, four to auto | Losses, one to four | Losses, four to auto | Of those outside TPC-H | ≥90% at four | ≥90% at auto |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 2.12× | 2.76× | 41.4% | 4 | 22 | 18 | 46 | 0 |
| Direct Vortex | 1.64× | 2.07× | 46.9% | 23 | 21 | 16 | 47 | 2 |
| ORC | 2.03× | 2.45× | 29.3% | 1 | 29 | 23 | 10 | 0 |
| Arrow IPC | 2.04× | 2.50× | 50.2% | 3 | 23 | 15 | 39 | 1 |

## Where to focus

- **Single-consumer work inside joins.** Three Parquet requests with
  filtered joins (Q03, Q05 and Q10) reported ten source workers but one
  operator worker in automatic mode. Together they took 0.671 s at
  1.50 cores. The same calls on ORC took 0.921 s at 1.35 cores. Check
  whether the scan workers can safely retain records and certify key
  ranges before the coordinator seals the index. The 24 stand-alone joins
  scaled better, averaging 7.55 cores with automatic settings.
- **Grouped state.** The four Parquet text and integer grouping calls
  went from 0.420 to 0.436 s while consuming 1.131 and 2.250 CPU seconds.
  Check how many keys workers send to the final merge, especially when an
  explicit key ordering bounds the output.
- **ORC and ordered consumers.** Check stripe count, whether source
  workers can feed an operator directly and which callbacks leave the
  caller waiting for the next ordered batch. The caller clock alone
  cannot separate waiting for I/O from waiting for another worker.
- **Reader ownership.** With one worker every source and operator
  reported one lane. Direct Vortex averaged 1.026 process cores and
  0.941 caller cores. File reads may run on a separate blocking I/O
  pool. These measurements cannot attribute the difference to a
  specific thread or prove an instantaneous thread cap.

## All 111 calls per input

Times are seconds. SQL through Arrow includes declaration, collection
and export. Collection includes the engine and other collection work.
Setup sums import, context and registration once per session. CPU, cores
and caller use the SQL-through-Arrow boundary. The last column includes
setup in both numerator and denominator. Cores are summed process CPU
divided by summed elapsed time. Caller uses only the calling thread.

| Input | Setting | Setup | SQL | Engine | Other collect | Collect | Export | SQL to Arrow | With setup | CPU | Cores | Caller | Cores with setup |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | one | 0.181 | 0.045 | 16.329 | 0.082 | 16.411 | 0.277 | 16.732 | 16.913 | 16.708 | 1.00 | 1.00 | 1.00 |
| Parquet | four | 0.180 | 0.045 | 7.475 | 0.084 | 7.558 | 0.284 | 7.887 | 8.067 | 22.645 | 2.87 | 0.91 | 2.83 |
| Parquet | auto | 0.181 | 0.045 | 5.654 | 0.094 | 5.748 | 0.278 | 6.072 | 6.252 | 32.025 | 5.27 | 0.88 | 5.15 |
| Direct Vortex | one | 0.182 | 0.047 | 21.288 | 0.211 | 21.499 | 0.276 | 21.822 | 22.003 | 22.382 | 1.03 | 0.94 | 1.03 |
| Direct Vortex | four | 0.182 | 0.046 | 12.769 | 0.219 | 12.988 | 0.292 | 13.325 | 13.507 | 39.887 | 2.99 | 0.85 | 2.97 |
| Direct Vortex | auto | 0.195 | 0.047 | 9.983 | 0.235 | 10.219 | 0.294 | 10.559 | 10.754 | 58.582 | 5.55 | 0.81 | 5.47 |
| ORC | one | 0.182 | 0.045 | 21.733 | 0.072 | 21.805 | 0.278 | 22.128 | 22.311 | 22.070 | 1.00 | 1.00 | 1.00 |
| ORC | four | 0.180 | 0.044 | 10.500 | 0.072 | 10.572 | 0.275 | 10.891 | 11.071 | 27.472 | 2.52 | 0.57 | 2.50 |
| ORC | auto | 0.180 | 0.045 | 8.643 | 0.073 | 8.715 | 0.276 | 9.035 | 9.215 | 35.530 | 3.93 | 0.50 | 3.88 |
| Arrow IPC | one | 0.180 | 0.045 | 14.379 | 0.065 | 14.444 | 0.274 | 14.762 | 14.943 | 14.738 | 1.00 | 1.00 | 1.00 |
| Arrow IPC | four | 0.180 | 0.044 | 6.859 | 0.066 | 6.925 | 0.278 | 7.248 | 7.428 | 20.790 | 2.87 | 0.92 | 2.82 |
| Arrow IPC | auto | 0.179 | 0.045 | 5.510 | 0.067 | 5.577 | 0.277 | 5.898 | 6.078 | 31.233 | 5.30 | 0.82 | 5.17 |

## Parquet by family

Each request appears once. Families describe complete calls, so timings
include the rest of each pipeline. The [comparison file](families.csv)
gives all three transitions for every family on all four inputs.
Saved times can be negative when the larger grant takes longer.

| Family | Calls | One, s | Four, s | Auto, s | Four cores used | Auto cores used | Four CPU, s | Auto CPU, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Distinct | 5 | 0.457 | 0.182 | 0.156 | 3.22 | 5.43 | 0.587 | 0.847 |
| Filters | 10 | 0.391 | 0.145 | 0.113 | 3.72 | 6.85 | 0.541 | 0.772 |
| Grouping | 25 | 2.635 | 1.280 | 1.132 | 3.21 | 6.13 | 4.112 | 6.940 |
| Joins | 24 | 4.154 | 1.450 | 0.954 | 3.71 | 7.55 | 5.381 | 7.202 |
| Lookups | 9 | 0.360 | 0.258 | 0.227 | 1.47 | 2.14 | 0.381 | 0.487 |
| Sets | 2 | 0.175 | 0.155 | 0.135 | 1.29 | 1.59 | 0.200 | 0.215 |
| TPC-H | 22 | 5.830 | 3.242 | 2.544 | 2.40 | 4.08 | 7.765 | 10.389 |
| Top-K | 9 | 0.798 | 0.457 | 0.313 | 2.47 | 5.23 | 1.130 | 1.638 |
| Wide scans | 4 | 1.892 | 0.676 | 0.457 | 3.71 | 7.65 | 2.507 | 3.495 |
| Windows | 1 | 0.040 | 0.041 | 0.041 | 1.00 | 1.00 | 0.041 | 0.041 |

## Same 101 Parquet requests across four engines

The [saved rival measurements](../worker-occupancy/README.md#four-engines-on-the-same-101-parquet-requests)
use the same host, inputs and SQL-through-Arrow boundary. Exclude the
eight constrained cases, the cast difference and the Q01 mismatch.
No new rival calls were made. The SQL-through-Arrow CPU columns count
all process threads, including auxiliary work.

| Engine | Four, s | Four CPU, s | Avg. cores | Auto, s | Auto CPU, s | Avg. cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | 6.920 | 19.582 | 2.83 | 5.336 | 27.400 | 5.14 |
| Polars | 2.453 | 8.977 | 3.66 | 1.833 | 12.698 | 6.93 |
| DuckDB | 3.026 | 10.557 | 3.49 | 2.280 | 14.555 | 6.38 |
| DataFusion | 2.716 | 9.804 | 3.61 | 2.108 | 14.425 | 6.84 |

## Scope

One unscored pass on `bd8e1a045eeef8c2495a28262d26a247d141483f`, in the order
one worker, four workers and automatic on each input. The host made ten
cores available. Children in automatic mode omit the explicit grant and
thread overrides. One worker retains the four-worker environment with a
public maximum of one. Each setting has six fresh sessions. The comparisons
include first use and the independently verified truncating cast in the
111-call totals. The preflight import order was corrected before the
first observation. Every run verified its expected results, resource
grants and budget. No caching, ordering or measurement change was made
between policies other than the declared settings. Single observations
cannot quantify run-to-run variation. These additional CPU timers stay
separate from the [standard workflow trial](../shared-worker-grants/README.md).
