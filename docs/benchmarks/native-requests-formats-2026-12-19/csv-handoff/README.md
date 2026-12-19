# Reusing declared CSV columns

Retain the [bounded handoff](../../../architecture/request-costs-2026-12-17.md#reusing-declared-csv-and-tsv-columns)
on `274187828`. All 159 frozen requests passed. CSV engine time fell from
52.320321 to 30.786857 seconds. All four input profiles improved in
aggregate. A single pair of observations cannot establish repeatability.

## Same 159 requests per column

Seconds summed before rounding. Only CSV ran again. The other columns
come from the [direct Vortex comparison](../direct-dictionary/README.md)
and the [full comparison](../shared-inputs/README.md). Each column
represents its own saved build. Polars has no comparable engine clock.
Collection includes engine time. Complete workflow includes setup,
collection and result delivery. Preparation and validation are separate.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 5.066 | 5.073 | 5.280 | 5.143 | 5.157 | 5.121 | 5.078 |
| Engine execution | Unavailable | 3.978 | 3.694 | 30.787 | 7.303 | 30.068 | 5.390 | 5.338 |
| Other work inside `collect()` | Unavailable | 1.042 | 0.803 | 93.777 | 0.832 | 0.824 | 0.879 | 0.875 |
| **Public `collect()`** | **2.043** | **5.021** | **4.497** | **124.564** | **8.135** | **30.892** | **6.269** | **6.214** |
| Result delivery | 7.032 | 0.019 | 0.019 | 0.022 | 0.019 | 0.020 | 0.023 | 0.023 |
| **Complete workflow** | **9.126** | **10.106** | **9.589** | **129.866** | **13.296** | **36.068** | **11.413** | **11.314** |

## What changed

The full-file discovery pass still read 58,671,985,254 bytes across
the requests. During execution, [reader bytes](reader.csv) fell from
[44,971,251,946](prior-reader.csv) to 22,445,147,097. Data read requests
fell from 686,437 to 342,631 and delivered batches from 46,246 to 30,151.
The reader kept the same requested fields, physical rows, workers and
row groups in each pair. All 115,007,550 decoded rows are accounted for.
No prepared input was written.

* 58 more requests avoided a second data read, bringing the total to 77.
  Slot 790 used the retained prefix and read 523,091,904 bytes of the
  2,579,000,453-byte file during execution. All 59 requests with fewer
  bytes had lower engine time. Together they saved 22.293256 seconds.
* The other 100 had unchanged byte counts. Their aggregate engine time
  increased 0.759791 seconds. Across the full cohort, 88 were faster
  and 71 slower in the engine, 81 faster and 78 slower in collection,
  and 79 faster and 80 slower for the complete workflow.
* Grouping, windows and strings saved 10.669, 5.954 and 3.530 engine
  seconds respectively. Collection outside the engine rose from 89.775
  to 93.777 seconds. The reader counters do not isolate the time spent
  on validation, type conversion or other work inside that interval.

## Reproduction and limits

The [run](run.json) used one fresh process per request, two workers, a
2 GiB limit and the existing 120-second timeout. All 53 independent
controls passed before the one attempt per request. The [20 regenerated
files](sources.csv) matched the previous 3,201,984,191 bytes by SHA-256.
The independent readback checked 8,005,012 rows. The readback receipt
hashes include local file identities and can differ across generations.

The [paired audit](verified.json) checked both sets of raw packets,
including native execution without fallback, the full declarations and
typed results. Three statistical fields per build used the existing
tolerance against the frozen oracle. The portable verifier checks the
recorded commitments, schedule, clocks, [observations](observations.csv)
and work counters. Verifying raw answers again requires the original
local archives. The original direct Vortex [failure](../README.md#direct-vortex-window)
remains separate.

From the repository root, print the table offline and list increases
with signed differences in engine, collection and workflow seconds.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/csv-handoff/verify_csv.py --regressions
```

For a separately authorized run, follow the [format procedure](../../../../benchmarks/traditional_analytics/query_surface/README.md#reproduce-on-a-clean-committed-build)
with `--only-format csv` throughout on the measured revision.
