<!-- SPDX-License-Identifier: Apache-2.0 -->

# What changed for public requests on #1745?

All **489 requests** returned the expected answers on [#1745](https://github.com/depsilon/shardloom/pull/1745).
Engine time fell by **22.96%** on the same Parquet and Arrow IPC files and
**54.72%** on prepared Vortex files. The largest change was in prepared
joins. Thirteen requests previously blocked by encoding now update their
aggregates directly. On the separate public `collect()` clock, ShardLoom
still took **10.30 times** as long as the saved Polars calls.

## Engine execution

Each total sums one `engine_execution_seconds` observation per request.
The two populations independently meet the [lower-total rule](../../skills/benchmarking.md)
and advance the local reference to `cb096110f`. The remaining 12 interface
controls are separate. The [previous comparison](../native-requests-2026-12-13/README.md)
preserves the original incomplete run and the intervening complete results.

| Input | Requests | #1737 · `8f6d0625e` | #1745 · `cb096110f` | Lower | Higher |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Same files** | **318** | **55.920738 s** | **43.081628 s** | **297** | **21** |
| ↳ Arrow IPC | 159 | 32.118777 s | 23.259785 s | 153 | 6 |
| ↳ Parquet | 159 | 23.801961 s | 19.821843 s | 144 | 15 |
| **Prepared Vortex** | **159** | **109.976983 s** | **49.801373 s** | **146** | **13** |

Every family total fell. The [individual observations](observations.csv)
retain every increase. Increases summed to 0.008509 s on the same files,
led by the shuffled Parquet anti-join with grouping (353, +0.004432 s)
and the million-row Parquet join (614, +0.003471 s). The prepared
increases summed to 0.005076 s. The largest was low-cardinality grouping
on five million rows (788, +0.004042 s). A single observation gives no
estimate of variance.

The original memory guard failure on high-cardinality grouping (789)
and deadline error on top-k (792) remain in the [original record](../native-requests-2026-12-13/observations.csv)
with missing engine times. Both returned 31 rows in this pass.

## What happened to the prepared joins?

The 34 joins are part of the 159 prepared requests. Every join improved.
They account for 46.793783 s of the 60.175610 s net reduction. The
five-million-row join alone (791) went from 29.282303 s to 8.125858 s.

| Decision on #1737 | Requests | #1737 engine | #1745 engine | Direct batches on #1745 |
| --- | ---: | ---: | ---: | ---: |
| Declined physical representation | 13 | 46.972156 s | 13.333785 s | 4,204 |
| Declined duplicate keys | 3 | 0.183633 s | 0.095761 s | 0 |
| Outside direct aggregation | 18 | 20.081415 s | 7.013874 s | 0 |
| **All prepared joins** | **34** | **67.237204 s** | **20.443421 s** | **4,204** |

* Both builds requested the same fact fields by count. Six joins needed
  14 fields and 28 needed 15, from a possible 38.
* All 13 previously blocked joins used [selected access to encoded values](../../architecture/native-request-optimization-coverage-2026-12-12.md#prepared-files-and-direct-matches).
  Their receipts record 8,095,289 matches, 7,029,861 aggregate updates
  and 129,282,734 validated cells. All three duplicate-key controls
  retained the ordinary join output across 138 batches.
* The other 18 also improved. The integrated comparison cannot isolate
  the time saved by any one change. Work counters describe what ran.

## Public collection on identical files

The [ShardLoom](../../../benchmarks/traditional_analytics/query_surface/adapters.py)
and [Polars](../../../benchmarks/traditional_analytics/query_surface/polars_adapter.py)
measurements include API work inside `collect()`. Both exclude declaration,
row export and independent validation. The adapter exposes no comparable
Polars engine time. Polars did not read the prepared Vortex files.

| Public calls | ShardLoom #1737 | ShardLoom #1745 | Polars 2.1.0, saved |
| --- | ---: | ---: | ---: |
| All 318 | 57.503122 s | 45.028684 s | 4.370911 s |
| Ratio to Polars | 13.16× | 10.30× | 1.00× |

ShardLoom had the lower public time on three calls. One was a small
Parquet intersection (16). The two million-row membership requests
(525 and 553) both returned zero rows. These comparisons reuse the
original 318 Polars observations with matching declarations, inputs
and limits. The original alternating execution order could not be
reproduced when reusing them.

### Where the public gap remains

The following four groups account for most of the 40.657772 s gap.
They include all scales and both matched formats for those families.

| Family | Calls | ShardLoom #1745 | Polars | Difference |
| --- | ---: | ---: | ---: | ---: |
| Windows | 26 | 13.123477 s | 0.695737 s | 12.427741 s |
| Joins including multiway | 68 | 8.930836 s | 0.849405 s | 8.081431 s |
| Grouped aggregation | 60 | 7.255420 s | 0.856810 s | 6.398610 s |
| Distinct | 8 | 5.475900 s | 0.147334 s | 5.328567 s |

## What the requests actually did

[Work counters](work.csv) pair each request from #1737 and #1745.
These observations point to specific work to investigate under the
[shared execution plan](../../architecture/phased-execution-plan.md#current-execution).

* **Ordering.** On the 318 matched requests, detached ordering rows fell
  from 688,437 to 221,174. Copied ordering payload fell from 18,334,852
  to 7,804,372 bytes. The [unchanged prefix checks](../../architecture/native-request-optimization-coverage-2026-12-12.md#retaining-the-same-ordered-rows)
  cover both an unchanged winner and a late replacement.
* **Windows.** Both builds detached 18,832,800 rows for windows. This is
  repeated work summed over requests. It says nothing about peak live
  memory. Inspect which partition orders can be proved before sorting
  and which payloads must outlive their input batches.
* **Input.** Both builds reported 59,758,038,699 data bytes read across
  the matched requests. Arrow IPC accounted for 59,179,504,208 bytes
  (99.03%) and copied 2,580,206,991 columnar buffer bytes with zero
  transferred. Data bytes exclude metadata and do not measure physical
  disk traffic. Verify projected reads and retained allocations at intake.
* **Join filtering.** Prepared filters rejected 1,051,286 of 2,117,331
  probes in both builds. Request-level totals cannot identify which
  consumer saved a lookup. [Sharing a completed filter](../../architecture/source-aware-execution-review-2026-12-13.md#sharing-a-completed-join-filter)
  needs evidence from the source and its consumer.

This run predates the filter sharing in [#1746](https://github.com/depsilon/shardloom/pull/1746)
and the Arrow IPC changes in [#1747](https://github.com/depsilon/shardloom/pull/1747).
It establishes no timing result for either. CG-5 and CG-6 still govern
competitive claims.

## How to reproduce the comparison

1. Use [the run manifest](requests.json) for the revision, release build,
   runtime hashes, protocol, environment and resource grants. It pins the
   [prior manifest](../native-requests-2026-12-13/requests.json) containing
   the original seeds, file hashes and 49 declarations. The [PR checks](https://github.com/depsilon/shardloom/actions/runs/49186177225)
   and [main workflow](https://github.com/depsilon/shardloom/actions/runs/49194081741)
   passed before execution.
2. The [generator](../../../benchmarks/traditional_analytics/query_surface/datasets.py)
   supplies 38 fact fields and four related tables. Sorted balanced inputs
   of 4,097 and 1,000,000 rows and shuffled null-heavy input of 100,003
   rows each exercise 49 cases. The sorted skewed five-million-row input
   exercises 12 preselected anchors. Use the same Arrow IPC batches of up
   to 8,192 rows, [Zstd Parquet files](../../../benchmarks/traditional_analytics/query_surface/expanded_inputs.py)
   and prepared Vortex files. Preparation is outside the clocks.
3. Preserve original sequence numbers. The matched population contains
   306 DataFrame and 12 Python SQL calls. The prepared population has
   153 and six. Small Parquet join, window and top-k each reuse the
   DataFrame result and add Python SQL, typed relation, embedded command
   and CLI SQL controls. Each request gets a fresh worker and session.
4. Use two threads, a 120-second deadline, a sampled 2.5 GiB external
   guard and a 2 GiB ShardLoom grant. Saved Polars used `engine="auto"`
   with no equivalent internal cap. The machine ran macOS 27.2.1 arm64
   on an Apple M5 with 16 GiB, Python 3.13.13, PyArrow 25.0.1 and Rust
   1.99.0. Hash inputs outside execution. File caches were uncontrolled.
   No concurrent task work, profiling or retries occurred during execution.
5. The [worker](../../../benchmarks/traditional_analytics/query_surface/expanded_worker.py)
   validates complete typed results against the independent SQLite reference,
   including duplicates, order and declared floating-point tolerances.
   Polars exposes no schema nullability. All 159 cross-format groups agreed
   on rows and schema. The 489 requests returned 10,311 rows including
   controls. No request used external execution as a fallback.

## Verify the saved results without running queries

Use Python 3.13 at the repository root. This checks the compact records,
rebuilds case identities and recomputes totals and exceptions. Each
`current_packet_sha256` identifies one compressed local receipt. In
`work.csv`, join on `seq` and select `prior` or `current` using `side`.
A blank means unavailable or inapplicable. An observed zero is explicit.
The compact files cannot replay validation of the full answers. Original
files, binaries and raw receipts stay outside the repository.

<details>
<summary>Check both manifests, all request pairs and the work counters</summary>

```sh
python3.13 -B - <<'PY'
import csv
import hashlib
import json
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path

if not __debug__:
    raise RuntimeError("Enable assertions for verification")
root = Path("docs/benchmarks/native-requests-integrated-2026-12-13")
prior = root.parent / "native-requests-2026-12-13"



def load(folder, name, digest):
    data = (folder / name).read_bytes()
    assert hashlib.sha256(data).hexdigest() == digest, name
    return json.loads(data) if name.endswith(".json") else list(csv.DictReader(data.decode().splitlines()))

manifest = load(root, "requests.json", "61f223b12cce4d6d3feb9213563f74a77ce81852f256fc229398bdad10b9b3de")
assert manifest["schema"] == "native_requests_integrated.v1"
assert manifest["current"]["revision"] == "cb096110f92419bc2e35862932d131e16d3ca2c4"
assert manifest["procedure"]["clocks"]["polars_engine"] is None
baseline = load(prior, "requests.json", manifest["prior_requests_sha256"])
assert baseline["builds"]["current"]["revision"] == manifest["prior_revision"]
assert baseline["observations_sha256"] == manifest["prior_observations_sha256"]
old = load(prior, "observations.csv", baseline["observations_sha256"])
rows = load(root, "observations.csv", manifest["observations_sha256"])
assert sum(int(r["rows"]) for r in rows) == 10311
assert len(rows) == len({r["current_packet_sha256"] for r in rows}) == 489
assert [(int(p["seq"]), p["original_status"]) for p in old if p["original_status"] != "passed"] == [
    (789, "guard_failed"), (792, "engine_error")
]
assert all(not p["original_engine_s"] for p in old if p["original_status"] != "passed")
assert Counter(r["role"] for r in rows) == dict(matched=318, prepared=159, interface=12)
same = "seq role profile format family query surface rows polars_saved_seq polars_collect_s".split()
for p, r in zip(old, rows, strict=True):
    assert all(p[k] == r[k] for k in same)
    assert p["current_status"] == r["current_status"] == "passed"
    assert p["polars_status"] == ("passed" if r["role"] == "matched" else "")
    assert len(bytes.fromhex(r["current_packet_sha256"])) == 32
    assert bool(r["polars_collect_s"]) == (r["role"] == "matched")
    if r["polars_collect_s"]:
        assert Decimal(r["polars_collect_s"]) > 0
    assert r["fact_projected_field_count"] == p["current_fact_projected_field_count"]
    for clock in ("engine_s", "collect_s"):
        assert Decimal(p["current_" + clock]) == Decimal(r["prior_" + clock]) > 0
        assert Decimal(r["current_" + clock]) > 0

sys.path[:0] = ["python/src", "benchmarks/traditional_analytics"]
from query_surface.corpus import corpus
from query_surface.expanded_catalog import build

recipes = baseline["queries"]
originals = {c.id: c for c in corpus(interactions="all", include_pending=False)}
assert len(recipes) == 49 and sum(q["anchor"] for q in recipes.values()) == 12
for q in recipes.values():
    case = build(q) if "cell" in q else originals[q["id"]]
    assert (case.identity, case.family) == (q["case_identity"], q["family"])
    assert sorted(case.relation.sources()) == q["sources"]
slots = [int(r["seq"]) for r in rows] + [int(r["polars_saved_seq"]) for r in rows if r["role"] == "matched"]
assert sorted(slots) == list(range(807))
for profile in ("small", "shuffled", "million", "scale"):
    wanted = {k for k, q in recipes.items() if profile != "scale" or q["anchor"]}
    for fmt in ("parquet", "arrow-ipc", "vortex"):
        group = [r for r in rows if r["profile"] == profile and r["format"] == fmt and r["role"] != "interface"]
        assert len(group) == len(wanted) and {r["query"] for r in group} == wanted
        for r in group:
            assert r["surface"] == recipes[r["query"]]["surface"]
            assert (r["role"] == "prepared") == (fmt == "vortex")
for query in ("top_k", "join", "window"):
    selected = [r for r in rows if r["query"] == query and r["profile"] == "small" and r["format"] == "parquet"]
    assert {r["surface"] for r in selected} == {"cli_sql", "python_sql", "embedded_workflow", "dataframe", "typed_relation"}
    assert len(selected) == 5 and sum(r["role"] == "interface" for r in selected) == 4


def total(group, key):
    return sum(Decimal(r[key]) for r in group)

for role in ("matched", "prepared"):
    group = [r for r in rows if r["role"] == role]
    print(role, "prior and current engine seconds", total(group, "prior_engine_s"), total(group, "current_engine_s"))
    faster = sum(Decimal(r["current_engine_s"]) < Decimal(r["prior_engine_s"]) for r in group)
    slower = sum(Decimal(r["current_engine_s"]) > Decimal(r["prior_engine_s"]) for r in group)
    print(role, "lower, higher, equal", faster, slower, len(group) - faster - slower)
    increases = [r for r in group if Decimal(r["current_engine_s"]) > Decimal(r["prior_engine_s"])]
    print("increases", [int(r["seq"]) for r in increases], total(increases, "current_engine_s") - total(increases, "prior_engine_s"))
    for fmt in sorted({r["format"] for r in group}):
        part = [r for r in group if r["format"] == fmt]
        print(fmt, "engine seconds", total(part, "prior_engine_s"), total(part, "current_engine_s"))
    for family in sorted({r["family"] for r in group}):
        part = [r for r in group if r["family"] == family]
        print(role, family, len(part), "engine seconds", total(part, "prior_engine_s"), total(part, "current_engine_s"))
        if role == "matched":
            print(family, "public gap", total(part, "current_collect_s") - total(part, "polars_collect_s"))
    if role == "matched":
        collect = total(group, "current_collect_s")
        reference = total(group, "polars_collect_s")
        print("public collect seconds", collect, reference, "ratio", collect / reference)
        print("lower public collect time", sum(Decimal(r["current_collect_s"]) < Decimal(r["polars_collect_s"]) for r in group))
joins = [r for r in rows if r["fact_projected_field_count"]]
assert len(joins) == 34 and all(r["role"] == "prepared" for r in joins)
print("join engine seconds", total(joins, "prior_engine_s"), total(joins, "current_engine_s"))
assert Counter(int(r["fact_projected_field_count"]) for r in joins) == {14: 6, 15: 28}
assert all(Decimal(r["current_engine_s"]) < Decimal(r["prior_engine_s"]) for r in joins)


def reason(r):
    if int(r["current_chains_declined_representation"]):
        return "representation"
    return "duplicates" if int(r["current_chains_declined_duplicates"]) else "other"

for label in ("representation", "duplicates", "other"):
    selected = [r for p, r in zip(old, rows) if r["fact_projected_field_count"] and reason(p) == label]
    direct = sum(int(r["source_batches_direct"]) > 0 for r in selected)
    assert (len(selected), direct) == {"representation": (13, 13), "duplicates": (3, 0), "other": (18, 0)}[label]
    assert all(int(r["chains_declined_representation"]) == 0 for r in selected)
    assert all(int(r["chains_declined_duplicates"]) == (label == "duplicates") for r in selected)
    print(label, len(selected), "direct", direct)
    print(label, total(selected, "prior_engine_s"), total(selected, "current_engine_s"))
for key in ("chains_considered", "chains_declined_duplicates", "chains_declined_representation",
            "source_batches_direct", "source_batches_declined", "aggregate_rows", "match_rows", "validated_cells"):
    print(key, sum(int(r[key]) for r in joins))
work = load(root, "work.csv", manifest["work_sha256"])
assert [(w["side"], w["seq"]) for w in work] == [(s, r["seq"]) for s in ("prior", "current") for r in rows]
cases = {r["seq"]: r for r in rows}
for w in work:
    r = cases[w["seq"]]
    if w["side"] == "current" and r["fact_projected_field_count"]:
        for key in ("source_batches_direct", "match_rows", "chains_considered", "aggregate_rows"):
            assert w["direct_aggregate_" + key] == r[key]
    for field in ("input_data_read_bytes", "input_metadata_read_bytes", "input_rows_decoded"):
        assert bool(w[field]) == (r["format"] != "vortex")
    for field, value in w.items():
        if field != "side" and not field.endswith("_reasons") and value:
            assert value.isdigit(), (field, value)
    assert int(w["runtime_filter_rejected_rows"]) <= int(w["runtime_filter_probe_rows"])
    assert int(w["direct_aggregate_aggregate_rows"]) <= int(w["direct_aggregate_match_rows"])
    adapter = r["format"] != "vortex"
    for key in ("native_input_window_rows_detached", "native_input_ordering_rows_detached",
                "native_input_ordering_payload_buffer_bytes_copied", "native_input_join_build_rows_detached",
                "native_input_columnar_buffer_bytes_copied", "native_input_columnar_buffer_bytes_transferred",
                "native_input_columnar_allocation_bytes_transferred", "native_source_ranked_selected_rows",
                "native_source_ranked_rank_rows", "native_source_ranked_payload_rows"):
        assert bool(w[key]) == adapter and (not adapter or w[key].isdigit())
    assert bool(w["native_input_parquet_parallel_range_tasks"]) == (r["format"] == "parquet")
    if adapter:
        assert int(w["native_input_columnar_buffer_bytes_transferred"]) <= int(w["native_input_columnar_allocation_bytes_transferred"])
        assert int(w["native_source_ranked_selected_rows"]) <= int(w["native_source_ranked_rank_rows"])
windows = [r for r in rows if r["role"] == "matched" and r["family"] == "windows"]
assert len(windows) == 26
print("window public collect seconds", total(windows, "prior_collect_s"),
      total(windows, "current_collect_s"), total(windows, "polars_collect_s"))
for side in ("prior", "current"):
    region = [w for w in work if w["side"] == side and cases[w["seq"]]["role"] == "matched"]
    assert len(region) == 318
    for key in ("input_data_read_bytes", "input_metadata_read_bytes", "native_input_window_rows_detached",
                "native_input_ordering_rows_detached", "native_input_ordering_payload_buffer_bytes_copied",
                "native_input_columnar_buffer_bytes_copied",
                "native_input_columnar_buffer_bytes_transferred"):
        ipc = [w for w in region if cases[w["seq"]]["format"] == "arrow-ipc"]
        print(side, key, total(region, key), "including IPC", total(ipc, key))
caps = [k.removesuffix("_executed") for k in work[0] if k.endswith("_executed")]
assert len(caps) == 6
for key in caps:
    for w in work:
        observed = bool(w[key + "_considered"])
        assert all(bool(w[key + "_" + field]) == observed for field in ("admitted", "declined", "executed"))
        assert bool(w[key + "_admission_reasons"]) == (int(w[key + "_admitted"] or 0) > 0)
        assert bool(w[key + "_decline_reasons"]) == (int(w[key + "_declined"] or 0) > 0)
        if observed:
            assert int(w[key + "_considered"]) == int(w[key + "_admitted"]) + int(w[key + "_declined"]) > 0
            assert int(w[key + "_executed"]) <= int(w[key + "_admitted"])
    for role in ("matched", "prepared"):
        for side in ("prior", "current"):
            counts = [w for w in work if w["side"] == side and cases[w["seq"]]["role"] == role
                      and w[key + "_considered"]]
            done = sum(int(w[key + "_executed"]) > 0 for w in counts)
            print(key, role, side, "requests with evidence", len(counts), "executed", done)
PY
```

</details>
