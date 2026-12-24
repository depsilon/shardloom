# Exact integer membership for scalar COUNT(DISTINCT)

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `38dba2554`.** The 111 Parquet SQL requests through Arrow
took 0.328891 s less (2.37%) than the
[decimal precision build](../decimal-precision/README.md). Including
setup, the total fell from 14.037781 to 13.709391 s. All 444 answers
verified. The 109 common Parquet workflows fell from 13.195217 to
12.872140 s.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 13.467865 | 13.138313 | 13.865002 | 13.536111 |
| Direct Vortex | 19.589090 | 19.651219 | 20.099199 | 20.159845 |
| ORC | 17.332577 | 16.928038 | 17.718795 | 17.306934 |
| Arrow IPC | 12.306622 | 11.962705 | 12.688295 | 12.341673 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Work avoided

The shared scalar aggregate only needs to know if each non-null integer
has appeared. Its value type is fixed by binding. The aggregate now
uses the same membership bitmap as the join validator for a bounded
interval and the existing integer partition for sparse keys. A worker
counts an insertion once. Equal intervals merge word by word. Different
intervals and sparse keys merge by value, so overlap across workers
cannot add a second contribution. The first nonempty worker can transfer
its state directly.

The bitmap has a fixed origin, a limit of four bytes per input row in the
admitting batch and a ceiling of 512 KiB. Its optional allocation needs
headroom. Every outlier still needs an exact, reserved slot. No global
state or answer survives a request. Grouped, decimal and floating-point
measures keep their existing equality and validation rules.

## What moved

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| DISTINCT family (5) | 546.950 → 163.210 | 178.384 → 188.465 | 675.587 → 200.068 | 535.554 → 148.451 |
| High cardinality (4) | 516.200 → 130.969 | 143.206 → 151.440 | 640.187 → 162.462 | 505.169 → 116.869 |
| Active users (1) | 30.750 → 32.241 | 35.178 → 37.025 | 35.400 → 37.606 | 30.385 → 31.582 |
| Q07 | 965.743 → 1003.906 | 1153.803 → 1156.372 | 958.300 → 978.964 | 925.313 → 965.124 |
| Q18 | 502.121 → 509.565 | 2208.022 → 2235.662 | 595.970 → 583.635 | 478.427 → 474.992 |
| Q21 | 716.420 → 703.896 | 573.515 → 572.327 | 748.209 → 741.615 | 685.629 → 704.924 |

The two rows below the DISTINCT family partition those five requests.
The four high-cardinality counts cover clustered, skewed and uniform
data, including uniform data at 256 MiB. Their engine time fell by
74.63% on Parquet, 74.62% on ORC and 76.87% on IPC. Direct Vortex was
already faster on these counts and rose by 5.75%. The separate active
user count and Q07 rose on all four inputs. A single pass does not
isolate the reason for those movements.

Peak native reservations cover the entire request, including concurrent
readers. In the uniform Parquet case they rose from 78.398 to 85.228 MiB
at the 2 GiB grant and from 66.914 to 66.949 MiB at 256 MiB. The first
figure measures all live reservations, so it cannot establish a change
in the size of the aggregate alone.

## Checks

Independent sets checked all eight integer types, signed and unsigned
extremes, zero, nulls, filters, changing dictionaries, partial overlap
and canonical duplicate measures. A focused test held an 8 KiB bitmap,
merged matching ranges under pressure, refused an uncredited sparse
growth, then verified cancellation and full credit release. The installed
wheel exercised two distinct counts on four formats through the DataFrame,
typed relation, native SQL, workflow and CLI entry points.

The candidate passed 332 focused native tests, 48 installed wheel tests,
53 harness tests, 3,438 workspace tests and four input preflights.
Formatting and Clippy passed. CSV, TSV and Avro remain on hold. The
case clocks, timing tables and build identities replayed byte for byte.
