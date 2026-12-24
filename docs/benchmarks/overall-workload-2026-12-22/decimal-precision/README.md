# Exact decimal precision bounds in the shared expression engine

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `0292f7ead`.** All 444 answers verified. The full Parquet
workflow fell by 0.260527 s (1.84%) against the
[shared declaration build](../declaration-owners/README.md).
All four inputs finished sooner.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 13.729307 | 13.467865 | 14.125529 | 13.865002 |
| Direct Vortex | 19.666733 | 19.589090 | 20.179120 | 20.099199 |
| ORC | 17.570425 | 17.332577 | 17.952312 | 17.718795 |
| Arrow IPC | 12.642018 | 12.306622 | 13.023567 | 12.688295 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## What changed

A single table holds the exact integer powers from 10⁰ through 10³⁸.
For a declared precision, compare the unsigned magnitude of the coefficient
to its exclusive limit. Rescaling and fractional padding use the same
factors. Only SQL literal inference needs an exact digit count.

Arithmetic, casts, reductions and explicitly rounded outputs keep their
existing metadata checks, error messages and observation boundaries. The
new tests compare against independent string lengths for positive and
negative boundary values, zero, both signed extremes and all 38 admitted
precisions. Checked integer exponentiation verifies the table for every
possible eight-bit exponent. The Python reference matrix still checks
rounding and wide intermediate values.

## Where time moved

| Input | Q01 prior engine, s | Q01 current engine, s | Change | Q06 change | Q07 change |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet | 0.780346 | 0.578175 | −25.91% | +1.41% | +3.70% |
| Direct Vortex | 0.880330 | 0.703715 | −20.06% | +0.93% | +5.69% |
| ORC | 0.885251 | 0.665186 | −24.86% | +2.26% | +2.97% |
| Arrow IPC | 0.802690 | 0.586693 | −26.91% | +1.16% | +1.54% |

Q01 combines grouped sums, means and checked arithmetic. Its Parquet engine
time fell by 0.202171 s. Q06 and Q07 rose on every input. One observation
cannot isolate the cost of a single operation or explain every movement.
Q01 is excluded from the four-engine cohort because the saved DataFusion
answer differs. Across those 109 queries, Parquet SQL through Arrow fell
from 13.258433 to 13.195217 s (0.48%).
