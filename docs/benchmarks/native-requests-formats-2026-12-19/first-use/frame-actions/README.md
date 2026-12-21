# Deferred frame actions and the first CLI launch

**Keep [the report and command build](../report-owners/README.md).**
Trial `01064f547` improved setup on 456 of 459 DataFrame requests.
The [original 489 workflows](../../../../skills/benchmarking.md#python-setup-on-the-frozen-request-series)
rose from 24.082950 to 24.499875 s. Preserve the trial as evidence.

## Where the time changed

The candidate moved projection rewrites, optional inspection and process
transport into existing Python modules loaded on demand. It left raw
CLI resource parsing in the client. A scan and join declaration loaded
269,932 bytes of Python source, down from 278,881. Both loaded 19
modules and created 18 data classes. The 343 declarations, 28 typed
windows and 4,663 inspected signatures and type hints matched.

DataFrame setup fell from 7.906555 to 7.638526 s and the median fell
from 17.173 to 16.466 ms. DataFrame collection outside the engine rose
0.084816 s. In total, 415 of 459 DataFrame workflows improved and their
sum fell 0.195913 s. The 318 matched requests saved 0.108612 s and the
159 prepared requests saved 0.088905 s.

All twelve interface controls count once. The first CLI SQL request
(795) rose from 0.042525 to 0.660482 s end to end. Its engine interval
rose from 0.003296 to 0.007362 s. Public collection outside the engine
rose from 22.802 to 636.513 ms. The next two CLI controls recorded
16.426 and 16.580 ms on that clock. The executable and library matched
the retained build byte for byte. One pass cannot attribute the launch
difference to a code path, operating system or cache state.

Excluding 795 would lower the remaining 488 workflows from 24.040425
to 23.839394 s. This sensitivity check uses the original records. The
decision preserves the first launch and the other eleven controls.

## All original requests

Seconds across 489 requests. The public collection clock contains
engine execution. Complete workflow adds setup and delivery once.

| Clock | Retained | Trial | Faster requests |
| --- | ---: | ---: | ---: |
| Setup and declaration | 8.097513 | 7.823921 | 482 |
| Engine execution | 12.818847 | 12.810642 | 235 |
| Other work inside `collect()` | 3.106621 | 3.804956 | 42 |
| Public `collect()` | 15.925468 | 16.615598 | 105 |
| Result delivery | 0.059969 | 0.060357 | 291 |
| Complete workflow | 24.082950 | 24.499875 | 437 |

## Per input

Seconds across 159 requests per column for the trial. The saved Polars
column uses Parquet. The twelve interface controls sit outside this table.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.576 | 2.595 | 2.587 | 2.581 | 2.581 | 2.577 | 2.577 |
| Engine execution | Unavailable | 3.957 | 3.684 | 10.255 | 4.904 | 29.029 | 5.183 | 5.149 |
| Other work inside `collect()` | Unavailable | 1.180 | 0.940 | 57.242 | 0.950 | 0.943 | 1.013 | 1.010 |
| **Public `collect()`** | **2.043** | **5.137** | **4.624** | **67.497** | **5.854** | **29.972** | **6.196** | **6.159** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.017 | 0.018 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.731** | **7.236** | **70.102** | **8.451** | **32.570** | **8.794** | **8.756** |

The four additional inputs used 80 byte-identical files with independent
readback. Across all 1,125 requests, setup fell 0.741692 s and engine
time fell 0.005100 s. Complete workflow rose from 144.132203 to
144.417630 s. This larger population is reported separately.

## Checks and reproduction

The [receipt](runs.json) records the source trees, build identities,
package inventory and paired answers. Each request ran once with two
workers and a 2 GiB grant. All 1,125 answers matched with the existing
tolerances. No external engine executed any ShardLoom request. The
318 saved Polars observations and two original failures are preserved.

Validation covered 3,442 workspace tests, the release dry run, 646
installed tests, 18 paired installed declarations, 560 answer controls
and the native binding suites. The comparison script initially expected
112 Python files on the retained side. Inventory showed 113 in each
wheel. Matching each installation to its own source and checking all
113 compiled files per installation passed before any timed request.
The receipt records source-suite skips. The two process-only cases
skipped in the public source suite passed against the installed wheel.

Recompute the six clocks, decision, slower requests and CLI history
from saved receipts without executing a query.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --frame-actions --regressions
```
