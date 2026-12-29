# TPC-H work by shared operator

The 22 queries used **41.6% of the engine time** across four inputs on
[the retained ranking build](../shared-completed-total-ranking/README.md)
(`47450444d`). They accounted for 9.691 s of 23.294 s. The
[typed merge trial](README.md) was dropped. None of its observations
enter these figures.

## What to test first

Each row assigns queries to one starting point. A query can exercise
several kinds of work. These are whole-query costs, so the percentages
are not predictions of savings.

| Shared work | Queries | Engine, s | TPC-H share | Four workers | Auto ten |
| --- | --- | ---: | ---: | ---: | ---: |
| Join keys through grouping | 03, 05, 09, 10, 18 | 2.716 | 28.0% | 83.6% | 64.1% |
| Repeated probes, existence and exclusions | 02, 04, 16, 21, 22 | 1.245 | 12.8% | 63.2% | 42.7% |
| Decimal expressions and filters | 01, 06, 14, 19 | 3.281 | 33.9% | 91.8% | 79.9% |
| Other joins, grouped subqueries and conditional sums | 07, 08, 11, 12, 13, 15, 17, 20 | 2.450 | 25.3% | 86.9% | 74.0% |

1. **Keep exact key positions through a chain of joins.** Check where
   the shared build reconstructs a key or copies the same payload.
   Reuse positions only under the same validated source and matching
   rules. Count positions consumed and groups actually published.
   Test repeated keys, missing matches, changed dictionaries, late
   errors and pressure. Q10 and Q18 have substantial time with idle
   workers. Q03, Q05 and Q09 provide different join shapes.
2. **Build a reusable answer for each eligible lookup key.** Check for
   repeated minima in Q02, existence in Q04 and Q22 and exclusions in
   Q16 and Q21. Preserve the difference between an empty set and a set
   containing NULL. A second supplier in Q21 must have a different key.
   Measure build, probe and final combination separately when deciding
   which part can benefit from more workers.
3. **Share validated decimal inputs and selected rows.** Q01 uses the
   same discounted price in two sums. Q06 and Q14 already approach 90%
   on automatic. Reduce repeated arithmetic or decoding before adding
   tasks. Compare checked scales, overflow order, all-NULL groups and
   selective masks. Q01 is the first TPC-H request. Its automatic
   utilization rises from 72.9% to 86.4% inside collection, so separate
   first-call costs from aggregate work.
4. **Check reuse and work amplification.** Q11, Q15, Q17 and Q20
   exercise grouped subqueries and repeated input. Q07 and Q08 test
   joins feeding derived expressions. Q12 tests complementary counts.
   Q13 checks that grouping a left join retains unmatched customers.
   Compare process CPU as well as elapsed time across worker settings.

The [earlier worker trace](../worker-handoffs/README.md) identified
caller work around build completion, probing and group output. It
predates the retained build. Verify reachability before treating those
spans as current costs. Use independent controls and the complete
111-statement workload for decisions. Keep query names and physical
format choices out of shared operator admission.

## How to reproduce the ranking

[Scored cases](../shared-completed-total-ranking/cases.csv) supply
engine milliseconds for one statement per input. The total adds the
four inputs before rounding. All 88 answers passed.
[Worker observations](../worker-scaling-completed-total-ranking/requests.csv)
supply CPU percentages separately. All 264 observations passed at one,
four and automatic ten workers. For each set of calls, divide summed
process CPU time by summed elapsed time multiplied by granted lanes.
Four and Auto cover SQL declaration through Arrow return. Auto collect
uses only the collection interval within the same automatic calls.
Session creation is outside both intervals. No worker timing enters
the scored engine columns.

| Query | Total, ms | Parquet | Direct Vortex | ORC | Arrow IPC | Four | Auto | Auto collect |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 1,566.192 | 347.885 | 468.385 | 416.402 | 333.521 | 88.7% | 72.9% | 86.4% |
| Q19 | 657.060 | 138.981 | 186.661 | 203.390 | 128.028 | 93.9% | 84.2% | 84.4% |
| Q09 | 653.773 | 145.662 | 214.858 | 180.546 | 112.707 | 87.2% | 73.1% | 73.2% |
| Q03 | 599.700 | 114.816 | 243.558 | 133.868 | 107.458 | 87.6% | 66.3% | 66.5% |
| Q14 | 555.043 | 141.201 | 141.706 | 155.558 | 116.578 | 94.9% | 89.0% | 89.2% |
| Q05 | 528.559 | 98.659 | 227.190 | 113.925 | 88.784 | 83.5% | 64.1% | 64.2% |
| Q06 | 502.404 | 109.263 | 135.636 | 152.968 | 104.536 | 96.9% | 88.9% | 89.2% |
| Q10 | 482.834 | 105.894 | 142.611 | 135.958 | 98.370 | 77.6% | 53.9% | 54.0% |
| Q18 | 450.889 | 96.166 | 147.387 | 126.540 | 80.796 | 79.6% | 59.3% | 59.5% |
| Q07 | 447.694 | 79.581 | 210.947 | 100.229 | 56.937 | 95.3% | 88.3% | 88.5% |
| Q08 | 429.886 | 99.167 | 146.357 | 115.943 | 68.420 | 87.4% | 77.9% | 78.1% |
| Q21 | 419.914 | 86.611 | 162.326 | 94.642 | 76.334 | 87.9% | 73.3% | 73.5% |
| Q12 | 416.207 | 92.028 | 118.809 | 118.236 | 87.133 | 92.3% | 75.4% | 75.6% |
| Q17 | 334.780 | 63.328 | 138.991 | 87.996 | 44.464 | 93.3% | 83.2% | 83.4% |
| Q04 | 305.933 | 54.902 | 145.678 | 61.492 | 43.861 | 62.8% | 39.0% | 39.2% |
| Q20 | 302.287 | 70.566 | 91.802 | 86.725 | 53.193 | 76.9% | 59.7% | 59.9% |
| Q15 | 250.795 | 58.052 | 64.029 | 83.382 | 45.333 | 87.0% | 73.2% | 73.6% |
| Q02 | 226.110 | 28.027 | 133.273 | 37.322 | 27.489 | 38.5% | 18.4% | 18.5% |
| Q13 | 186.172 | 63.692 | 47.120 | 43.784 | 31.576 | 73.8% | 46.5% | 46.7% |
| Q16 | 168.566 | 46.678 | 41.997 | 47.447 | 32.445 | 51.3% | 31.3% | 31.5% |
| Q22 | 124.420 | 33.972 | 34.628 | 29.708 | 26.112 | 43.3% | 22.3% | 22.4% |
| Q11 | 82.201 | 20.320 | 17.980 | 28.240 | 15.661 | 52.6% | 33.5% | 33.9% |
| All 22 | 9,691.416 | 2,095.451 | 3,261.928 | 2,554.301 | 1,779.735 | 84.7% | 68.4% | 70.2% |
