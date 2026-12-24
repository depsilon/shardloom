# Load Python expressions and result schema readers on demand

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `c2b4bbcd2`.** All 444 answers verified. On the 111 Parquet
requests SQL through Arrow rose by 0.134289 s (0.97%). Including setup,
the total rose from 14.037781 to 14.151544 s. Only this experiment was
reverted. The [decimal precision build](../decimal-precision/README.md)
remains the reference.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 13.467865 | 13.597754 | 13.865002 | 13.999291 |
| Direct Vortex | 19.589090 | 19.792910 | 20.099199 | 20.305661 |
| ORC | 17.332577 | 17.541612 | 17.718795 | 17.929354 |
| Arrow IPC | 12.306622 | 12.433896 | 12.688295 | 12.823127 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## What changed

The Python adapter deferred imports for typed column expressions, scalar
constructors and result schema readers. Plain SQL could run without
loading these modules. A string projection loaded just the constructors.
A typed transformation loaded the operators. Schema inspection after
closing the context still worked. The experiment preserved the shared
native plan, session policy and every format adapter.

## First use and subsequent declarations

Follow the [first-use split](../first-use/README.md) in file order. Take
the first statement for each profile and memory grant, then the other
statements. Only this split excludes the independently checked cast.
Session setup covers imports, context creation and registration across
the six sessions. Values below are milliseconds, summed within each
column.

| Input | Prior setup | Trial setup | Prior first 6 SQL | Trial first 6 SQL | Prior later 104 SQL | Trial later 104 SQL |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 172.778 | 152.253 | 26.955 | 27.387 | 15.400 | 15.393 |
| Direct Vortex | 171.319 | 151.698 | 26.842 | 27.566 | 16.805 | 16.720 |
| ORC | 171.493 | 153.496 | 26.423 | 27.154 | 15.431 | 15.360 |
| Arrow IPC | 172.082 | 152.682 | 27.023 | 27.797 | 15.219 | 15.174 |

Parquet context creation fell from 157.337 to 137.520 ms. SQL declaration
across all 111 statements rose from 42.495 to 42.910 ms. The later
declarations changed by less than 0.1 ms in total per format. Investigate
initialization shared by all sessions before splitting more modules.

The native library and CLI matched the parent byte for byte. Engine
execution accounted for 129.889 ms of the 134.289 ms Parquet increase.
This single observation determines retention but cannot establish that
the Python edits caused the engine variation.

Source checks covered 226 tests, including import boundaries, expression
owners, annotations and SQL surface parity. Two installed-only tests ran
as part of the 49 wheel checks. The optional pandas check was unavailable.
Workspace tests passed with the held reader suites excluded. Rebuilding
the report from the stored observations reproduced the tables, case
clocks and identities byte for byte.
