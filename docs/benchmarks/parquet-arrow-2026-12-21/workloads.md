# How the large profiles affect a decision

On December 22 the maintainer retained the [dictionary change](dictionary-consumption/README.md)
and asked to count both 1M and 5M results. Its original 489 comparison
remains a loss. Keep both facts in the record. The next build starts
from that exact runtime.

## Decision for new native trials in this series

Use equal weight per workload as the working assumption. No workload
mix was supplied. For each workload, divide the candidate total by
the immediate retained parent's total for that **same clock**.

- The 489 total counts setup, public collection and result delivery
  once per request, including the twelve interface controls.
- Use the sum of the 13 SQL-through-Arrow observations for 1M.
- Use the separate sum of the 13 SQL-through-Arrow observations for 5M.

Take the geometric mean of these three ratios. A value below one
qualifies after all answer, resource, ownership and native execution
checks pass. Compare the exact product to one before rounding. A tie
keeps the parent. Report each component and the equivalent calculation
with engine clocks separately. Engine execution already occurs within
each workflow. Neither the engine ratios nor the combined 26 total
count a second time. Keep ORC and direct Vortex as separate checks.
Do not compare elapsed time from different clocks or use rival timings
to select the ShardLoom parent.

This gives each workload a vote independent of its units or length.
The scale cases favor large Parquet inputs. The 489 emphasize fresh
calls across formats. Neither represents a known production mix.
The same fixed 10K window appears in each scale profile, so its two
observations provide controls and cannot establish window scaling.
Only a complete paired record can advance the parent. One observation
per case cannot show repeatability. Report increases even on a win.

## Reassessment of the five trials from the ranked count parent

Negative changes are improvements. The last column gives the geometric
mean change. These comparisons share a parent and cannot be added.
They leave the original observations and flags intact.

| Workflow change | Parent | 489 | 1M | 5M | Equal weight |
| --- | --- | ---: | ---: | ---: | ---: |
| [window-partition-histogram](window-partition-histogram/README.md) | ranked-key-sweep | +0.02% | +2.23% | +12.96% | +4.92% |
| [borrowed-text-predicate](borrowed-text-predicate/README.md) | ranked-key-sweep | +3.22% | -5.39% | -12.29% | -5.03% |
| [exact-source-intervals](exact-source-intervals/README.md) | ranked-key-sweep | +0.44% | -9.38% | -14.93% | -8.17% |
| [ordered-page-cutoff](ordered-page-cutoff/README.md) | ranked-key-sweep | +0.31% | -4.27% | -4.99% | -3.01% |
| [dictionary-consumption](dictionary-consumption/README.md) | ranked-key-sweep | +0.67% | -6.26% | -9.79% | -5.22% |

| Engine change | Parent | 489 | 1M | 5M | Equal weight |
| --- | --- | ---: | ---: | ---: | ---: |
| [window-partition-histogram](window-partition-histogram/README.md) | ranked-key-sweep | -1.02% | +2.24% | +13.16% | +4.62% |
| [borrowed-text-predicate](borrowed-text-predicate/README.md) | ranked-key-sweep | +2.48% | -7.18% | -12.80% | -6.04% |
| [exact-source-intervals](exact-source-intervals/README.md) | ranked-key-sweep | +0.12% | -10.46% | -15.30% | -8.77% |
| [ordered-page-cutoff](ordered-page-cutoff/README.md) | ranked-key-sweep | -0.25% | -5.04% | -5.15% | -3.51% |
| [dictionary-consumption](dictionary-consumption/README.md) | ranked-key-sweep | +0.40% | -7.29% | -10.05% | -5.75% |

Retain dictionary consumption. Test exact source intervals and ordered
page rejection together against this new parent before integrating.
The borrowed text work overlaps the interval change and regressed the
489 workflows more. Leave it out. The window histogram lost at both
sizes and remains out. Further work on windows needs a different
mechanism and a test with growing partitions.

From this directory run `python3.13 -IB workloads.py`. The [verifier](workloads.py)
uses each study's source identities, exact parent, checked clocks,
13 requests per size, retained rival controls and 833 native results.
It reads only saved evidence. The underlying [run protocol](README.md)
and original per-study tables remain available.
