# Grouped decimal validation on direct Vortex

[Timing breakdown](timings.md) · [Case clocks](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md#comparing-a-change-to-one-reader)

**Drop the change.** Both builds verified all 111 answers on the same
Vortex files. From [the retained parent](../oriented-witnesses/README.md)
to `63742dd703453765164ac1b7bbab73e2c0630308`, engine time went from
23.089546 s to 23.739791 s. SQL through Arrow went from 23.597785 s to
24.258269 s. The unchanged Parquet reference remains in force.

The experiment allowed an unrestricted grouped SUM or AVG to discharge
validation of the same held decimal field before moving a membership
test. A separate small fixture showed the planner moving membership ahead
of one inner join. It still expanded the earlier join before filtering.
On the full input, Q18 engine time rose from 2.187728 s to 2.329908 s.
One trial cannot attribute the entire change in time to the planner.
