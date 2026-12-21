# Parquet dictionary coverage trial, December 21

**Dropped.** Keep the [ordered integer grouping build](../bounded-key-sums/README.md).
The experiment kept an owner for each eligible encoded window, checked the
requested coordinates against that window and passed covered positions to
the existing consumer. It changed the Parquet reader only. No candidate
runtime code is included in this evidence directory.

| One execution of each affected request | Parent engine | Candidate engine |
| --- | ---: | ---: |
| 13 queries at 1M rows | 132.478 ms | 146.761 ms |
| 13 queries at 5M rows | 494.226 ms | 533.113 ms |
| Complete scale set | 626.703 ms | 679.874 ms |
| 159 smaller matched queries | 3.860308 s | 3.873497 s |
| Same queries plus 12 interface controls | 3.877026 s | 3.887554 s |

The 5M two-key query reused 2,750,000 field rows, up from zero. Top 100
copied 523,328 columnar buffer bytes, down from 29,492,358, yet its engine
time rose by 32.451 ms. This invalidates a decision based on copied bytes
alone. The counters do not isolate validation or prove why execution slowed.
A new trial needs a way to avoid repeated work at the consuming operation,
with proof that all required values still undergo validation.

## Controls and evidence

The [protocol and checks](runs.json) identify the retained control, local
candidate commit and tree, native artifacts, individual receipts and file
digests. The 26 larger queries ran with four workers. The 171 smaller
requests used two. Each used the original 2 GiB limit, serial requests,
no warmup, no retry and no cache manipulation. All 197 results passed.
The other inputs and saved competitor measurements were untouched.

- [Scale inputs and answers](scale.json), [per-query changes](changes.csv)
  and [source and execution counters](work.csv) cover the scale set.
- [Request observations](observations.csv) join to [public clocks](public-clocks.csv)
  by sequence and receipt digest. Each row in the smaller set can be
  checked against the same sequence in the retained control.
- The large and small sets use different contracts. Their totals stay
  separate. The 159 rows are a subset of the 171, not an additional pass.
