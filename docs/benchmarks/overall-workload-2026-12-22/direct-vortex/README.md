# Direct Vortex control on the selected decimal build

[Timing and omissions](timings.md) · [111 cases](cases.csv) ·
[Input identities](manifest.json) · [Execution identities](environment.json) ·
[Parquet parent](../selected-decimals/README.md) ·
[Replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

The same installed ShardLoom build, SQL, Arrow return and resource limits
apply to both inputs. The 17 native files came from the same Parquet
sources. Independent readback checked all 28,299,564 rows and 421,212,759
values before scoring. The input writer and readback are outside the query
clock. Reuse this exact generation so a writer change cannot move the
execution baseline.

Direct Vortex verified 99 of 111 answers, including the separately checked
integer cast. The raw comparison retains that case as a semantic difference
from the supplied answer. Eleven calls reached the five-second limit.
The ordered two-key aggregate could not reserve another 16 MiB at 256 MiB.
No timeout substitution or complete Vortex total is valid. The Parquet
decision and competitor observations are unchanged.

A separate fixture exposed two places where the shared engine can lose a
bound. An ordering key with a nullable declaration can force a complete
sort even when no value is missing. An encoded measure can stop an ordered
aggregate from discarding losing groups. Check both mechanisms across
inputs while preserving late errors and all contributions to winning keys.
