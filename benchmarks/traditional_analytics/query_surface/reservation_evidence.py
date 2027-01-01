# SPDX-License-Identifier: Apache-2.0
"""Untimed native reservation controls. Read the frozen result before export."""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

from .evidence import no_fallback


RESOURCE = "execution_resource_"
OBSERVED = RESOURCE + "observed_native_"
EXCLUSIONS = "excludes_cli_envelope_formatting_provider_bypass_allocations_and_process_rss"
SESSION_SCOPE = "session_pool_lifetime_including_preparation_and_retained_owners;" + EXCLUSIONS
ALLOCATION_SCOPE = "current_allocation_including_preparation_and_retained_owners;" + EXCLUSIONS
MEMORY_SCHEMA = "native-reservations-v1"


def _rss_bytes():
    """Optional process snapshot after collect. This is neither a peak nor a pool size."""
    try:
        if sys.platform.startswith("linux"):
            pages = Path("/proc/self/statm").read_text().split()
            return int(pages[1]) * os.sysconf("SC_PAGE_SIZE")
        if sys.platform == "darwin":
            rss = subprocess.check_output(
                ["/bin/ps", "-o", "rss=", "-p", str(os.getpid())], timeout=5,
            )
            return int(rss) * 1024
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        pass
    return None


def _bytes(value):
    if type(value) is int and 0 <= value < 2**64:
        return value
    if (isinstance(value, str) and value.isascii() and value.isdecimal()
            and int(value) < 2**64):
        return int(value)
    raise ValueError("invalid native reservation evidence")


def collect_memory(fields, before, after):
    """Verify one serialized native collect within an unchanged allocation.

    Call only around collect on an exclusively owned session, before any
    export, schema conversion or other operation can readmit the pool.
    """
    if (fields.get(RESOURCE + "memory_observation_scope") != SESSION_SCOPE
            or fields.get(RESOURCE + "allocation_memory_observation_scope") != ALLOCATION_SCOPE
            or after.get("native_owner_initialized") is not True):
        raise ValueError("unverified native reservation scopes")
    grant = _bytes(fields.get(RESOURCE + "admitted_memory_bytes"))
    if not grant or after.get("memory_limit_bytes") != grant:
        raise ValueError("collection grant differs from snapshot")
    if before.get("native_owner_initialized") is True:
        live_before = _bytes(before.get("reserved_bytes"))
        prior = before.get("allocation_sequence")
        sequence = 0 if prior is None and before.get("allocation_start_reserved_bytes") is None else _bytes(prior)
        previous = _bytes(before.get("peak_reserved_bytes"))
        count = _bytes(before.get("completed_executions"))
        if before.get("memory_limit_bytes") != grant or live_before > previous:
            raise ValueError("collection changed an existing grant or start population")
    elif before.get("native_owner_initialized") is False and all(
            before.get(k) is None for k in ("reserved_bytes", "peak_reserved_bytes",
                                           "allocation_peak_reserved_bytes", "allocation_sequence",
                                           "allocation_start_reserved_bytes", "completed_executions")):
        # No pool existed. This is the only case where an absent start is zero.
        live_before = previous = count = sequence = 0
    else:
        raise ValueError("missing pre-collection reservation evidence")
    if _bytes(after.get("completed_executions")) != count + 1:
        raise ValueError("expected exactly one completed native execution")
    peaks = {}
    for key in ("peak_reserved_bytes", "allocation_peak_reserved_bytes", "reserved_bytes",
                "allocation_start_reserved_bytes", "allocation_sequence"):
        peaks[key] = _bytes(fields.get(OBSERVED + key))
        if peaks[key] != _bytes(after.get(key)):
            raise ValueError(f"collection and frozen result disagree on {key}")
    if peaks["allocation_sequence"] != sequence + 1:
        raise ValueError("native collect requires exactly one allocation admission")
    start = peaks["allocation_start_reserved_bytes"]
    session = peaks["peak_reserved_bytes"]
    allocation = peaks["allocation_peak_reserved_bytes"]
    end = peaks["reserved_bytes"]
    if not (max(start, end) <= allocation <= grant and max(previous, allocation) <= session):
        raise ValueError(
            f"inconsistent native peak populations: start={start}, end={end}, "
            f"allocation={allocation}, grant={grant}, previous={previous}, session={session}"
        )
    return dict(
        schema=MEMORY_SCHEMA,
        scope="exclusive_native_collect_including_in_call_preparation_before_export",
        allocation_sequence=peaks["allocation_sequence"],
        retained_before_call_bytes=live_before,
        session_peak_bytes=session,
        allocation_peak_bytes=allocation,
        execution_peak_bytes=allocation,
        retained_start_bytes=start,
        retained_at_completion_bytes=end,
        incremental_peak_above_start_bytes=allocation - start,
        output_retained_bytes=None,
        process_rss_after_collect_bytes=_rss_bytes(),
        untracked_bytes=None,
        excluded_from_pool=EXCLUSIONS,
    )


def _one(native_session, rows, validate):
    if native_session.snapshot()["reserved_bytes"] not in (0, None):
        raise ValueError("control session still owns prior output")
    source = native_session.from_range("h", 50, 1, rows)
    plan = native_session.sql(
        "SELECT h * 2 AS h FROM 'memory://hold'", sources=[("memory://hold", source)]
    )
    plan.prepare()
    before = native_session.snapshot()
    result = plan.collect()
    after = native_session.snapshot()
    fields = dict(result.report)
    no_fallback(fields)
    if fields.get("resident_native_preparation_reused") != "true":
        raise ValueError("expected the prepared native plan")
    proof = collect_memory(fields, before, after)
    if validate is not None:
        validate(fields)
    plan.release_prepared()
    del plan, source
    retained = _bytes(native_session.snapshot()["reserved_bytes"])
    if (not retained or proof["retained_before_call_bytes"] != proof["retained_start_bytes"]
            or retained + proof["retained_start_bytes"] != proof["retained_at_completion_bytes"]):
        raise ValueError("could not isolate the retained output")
    proof.update(output_retained_bytes=retained, rows=rows)
    values, info = result.row_export()
    if (not info["complete"] or len(values) != rows
            or any(value != {"h": 2 * (i + 50)} for i, value in enumerate(values))):
        raise ValueError("wrong independent range output")
    if (_bytes(native_session.snapshot()["allocation_sequence"]) <= proof["allocation_sequence"]
            or dict(result.report) != fields):
        raise ValueError("expected separate export admission and a frozen collection report")
    del values, result
    if native_session.snapshot()["reserved_bytes"] != 0:
        raise ValueError("control result did not release its final reservation")
    return proof


def reservation_controls(native, validate=None):
    """Exercise both orderings and both isolated requests with the same grant."""
    large, small = 196_609, 257
    runs = {}
    for label, lengths in (
        ("large_small", (large, small)), ("small_large", (small, large)),
        ("large", (large,)), ("small", (small,)),
    ):
        session = native.Session(native.ExecutionResources(64 << 20, 2))
        try:
            runs[label] = [_one(session, n, validate) for n in lengths]
        finally:
            session.close()
    big, little = runs["large_small"]
    if little["session_peak_bytes"] < big["session_peak_bytes"]:
        raise ValueError("session peak lost history")
    small_runs = [little, runs["small_large"][0], runs["small"][0]]
    large_runs = [big, runs["small_large"][1], runs["large"][0]]
    if (max(r["execution_peak_bytes"] for r in small_runs)
            >= min(r["execution_peak_bytes"] for r in large_runs)
            or runs["small"][0]["session_peak_bytes"] >= big["session_peak_bytes"]):
        raise ValueError("operation or independent session inherited the large peak")
    return runs
