<!-- SPDX-License-Identifier: Apache-2.0 -->

# Public requests on the December 13 merge

[PR #1737](https://github.com/depsilon/shardloom/pull/1737) reduced the total
engine time of both complete populations. Prepared joins requested fewer
columns, but **none of the 34 prepared joins aggregated directly**. The
later [encoding changes](../../architecture/native-request-optimization-coverage-2026-12-12.md#prepared-files-and-direct-matches)
have separate correctness evidence. These times apply only to the merge.
The pull request passed 47 checks. The [main workflow](https://github.com/depsilon/shardloom/actions/runs/49119295781)
passed all 44 jobs on its second attempt after a runner disconnected.
The retry used the same revision and did not repeat the comparison.

## Engine execution

Each number sums one `engine_execution_seconds` observation per request.
Each population has its own decision. The interface controls do not count
toward either total.

| Input | Requests | Original `8043f0723` | Prior `b4f8332cc` | Merge `8f6d0625e` | Change from prior |
| --- | ---: | ---: | ---: | ---: | ---: |
| Same Parquet and Arrow IPC files | 318 | 60.256309 s | 63.828426 s | 55.920738 s | −12.39% |
| Prepared Vortex files | 159 | Incomplete | 157.447014 s | 109.976983 s | −30.15% |

The lower complete totals become the local reference under the
[benchmark policy](../../skills/benchmarking.md). The 318 same-file requests
included 28 slower cases. The 159 prepared requests included 11. All 489
returned their expected complete answers, including 12 interface controls.
The original high-cardinality grouping request 789 hit the memory guard.
Request 792, top-k, exceeded its deadline. Both now return 31 rows. Keep
the two missing original observations blank.

The 34 prepared joins are a subset of the 159. Their engine sum changed
from 109.010409 s to 67.237204 s. Their fact scans previously requested 38
fields each. Six now request 14 and 28 request 15. The engine considered
16 chains for direct aggregation. Three had duplicate keys and 13 declined
their physical encoding. All used the ordinary native join output.
The counts cannot isolate the cause of the timing change.

## Public collection

Across the same 318 requests, ShardLoom's public `collect()` calls totaled
57.503122 s and the saved Polars 2.1.0 calls totaled 4.370911 s. ShardLoom
took 13.16 times as long on this clock. The calls include API overhead.
The Polars adapter exposes no comparable engine measurement. It did not
run on the prepared Vortex files. The reused observations preserve the
original files, declarations, versions and limits. Reuse prevented
alternating engines in the new pass.

## Scope and reproducibility

* [Requests](requests.json) records the exact revisions, release build
  command, runtime hashes, input hashes, seeds and typed declarations.
  The [generator](../../../benchmarks/traditional_analytics/query_surface/datasets.py)
  supplies a 38-column fact table and four related tables. Balanced
  4,097-row, shuffled null-heavy 100,003-row and balanced million-row
  inputs each exercise 49 declarations. The five-million-row skewed input
  exercises 12 preselected anchors. Each declaration runs on Arrow IPC,
  Parquet and prepared Vortex. Conversion to Vortex is outside execution.
* [Observations](observations.csv) preserves the original sequence numbers,
  and statuses, including the saved Polars partners. `current` always
  means the #1737 merge. Each `current_packet_sha256` identifies the
  compressed receipt for that row in the local archive. The build records
  include the hash of each run's full receipt manifest. The top-k, join
  and window controls use the same small Parquet data
  through five interfaces. Each reuses one DataFrame case and adds four
  controls. Empty work columns mean the request is outside the 34 prepared
  joins. An observed zero is recorded as zero.
* Apple M5, 16 GiB, macOS 27.2.1 arm64, Rust 1.99.0, Python 3.13.13,
  PyArrow 25.0.1. Every call had a fresh worker and session, two threads,
  a 120-second deadline and a sampled 2.5 GiB external guard. ShardLoom
  had a 2 GiB internal grant. Polars had no matching internal cap. Caches
  were uncontrolled. No retries, profiling or concurrent local task work
  occurred during execution. One observation cannot estimate variance.
* The [worker](../../../benchmarks/traditional_analytics/query_surface/expanded_worker.py)
  checks typed answers against the independent SQLite reference, preserving
  duplicates, ordering and declared float tolerances. The Polars check
  omits schema nullability because its schema does not expose it. All 159
  ShardLoom answers matched across the three formats. No request invoked
  an external engine as a fallback. This comparison closes no competitive
  gate. CG-5 and CG-6 still govern competitive claims.

## Check the record without executing queries

Use Python 3.13 from the repository root. This check rebuilds all 49 case identities,
checks coverage and sequence numbers and recomputes the separate totals. Raw receipts,
file data and binaries remain in the local evidence archive. Checking the
compact record cannot independently replay the raw row validations.

```sh
PYTHONPATH=python/src:benchmarks/traditional_analytics python3.13 -B - <<'PY'
import csv, hashlib, json
from collections import Counter
from decimal import Decimal
from pathlib import Path
from query_surface import expanded_catalog
from query_surface.corpus import corpus

root = Path("docs/benchmarks/native-requests-2026-12-13")
manifest = json.loads((root / "requests.json").read_bytes())
data = root / "observations.csv"
assert hashlib.sha256(data.read_bytes()).hexdigest() == manifest["observations_sha256"]
with data.open(newline="") as stream:
    rows = list(csv.DictReader(stream))
native = [int(r["seq"]) for r in rows]
partners = [int(r["polars_saved_seq"]) for r in rows if r["polars_saved_seq"]]
assert len(rows) == 489 and native == sorted(native)
assert sorted(native + partners) == list(range(807))
assert len({r["current_packet_sha256"] for r in rows}) == len(rows)
base = {c.id: c for c in corpus(interactions="all", include_pending=False)}
queries = manifest["queries"]
assert len(queries) == 49 and sum(q["anchor"] for q in queries.values()) == 12
for q in queries.values():
    case = expanded_catalog.build(q) if "cell" in q else base[q["id"]]
    assert (case.identity, case.family) == (q["case_identity"], q["family"])
expected = {(p, name, fmt, q["surface"])
            for p in manifest["profiles"] for name, q in queries.items()
            if p != "scale" or q["anchor"] for fmt in ("arrow-ipc", "parquet", "vortex")}
expected.update(("small", name, "parquet", surface)
                for name in ("join", "top_k", "window")
                for surface in ("cli_sql", "embedded_workflow", "python_sql", "typed_relation"))
assert len(expected) == len(rows)
assert expected == {(r["profile"], r["query"], r["format"], r["surface"]) for r in rows}
assert Counter(r["role"] for r in rows) == dict(matched=318, prepared=159, interface=12)
assert {r["seq"]: r["original_status"] for r in rows if r["original_status"] != "passed"} == {
    "789": "guard_failed", "792": "engine_error"}
for r in rows:
    assert r["prior_status"] == r["current_status"] == "passed"
    assert len(bytes.fromhex(r["current_packet_sha256"])) == 32
    assert r["polars_status"] == ("passed" if r["role"] == "matched" else "")
    if r["role"] == "matched":
        assert abs(int(r["seq"]) - int(r["polars_saved_seq"])) == 1
    assert (r["role"] == "prepared") == (r["format"] == "vortex")
    assert (r["role"] == "matched") == bool(r["polars_collect_s"])
    assert (r["original_status"] == "passed") == bool(r["original_engine_s"])
    assert Decimal(r["current_engine_s"]) > 0 and Decimal(r["prior_engine_s"]) > 0
joins = [r for r in rows if r["current_fact_projected_field_count"]]
assert len(joins) == 34 and all(r["role"] == "prepared" for r in joins)
assert {r["prior_fact_projected_field_count"] for r in joins} == {"38"}
assert Counter(int(r["current_fact_projected_field_count"]) for r in joins) == {14: 6, 15: 28}
for key, count in (("chains_considered", 16), ("chains_declined_duplicates", 3),
                   ("chains_declined_representation", 13), ("source_batches_direct", 0),
                   ("aggregate_rows", 0)):
    assert sum(int(r["current_" + key]) for r in joins) == count
for role in ("matched", "prepared"):
    group = [r for r in rows if r["role"] == role]
    for field in ("prior_engine_s", "current_engine_s"):
        print(role, field, sum(Decimal(r[field]) for r in group))
    if role == "matched":
        for field in ("current_collect_s", "polars_collect_s"):
            print(role, field, sum(Decimal(r[field]) for r in group))
PY
```
