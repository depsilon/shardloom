# SPDX-License-Identifier: Apache-2.0
"""Check saved cells after the Q19 container list correction. Never rerun a query."""

from __future__ import annotations

import hashlib
import json

from native_workflow_protocol import strict_json
from .packet import ANSWERS, digest
from .score import replay
from .vortex_inputs import check_seal

FIRST = {
    "ShardLoom": "61642ebd750e711529bb739d4e866b8de80b9254f1a96266b3dfee82936cd814",
    "Polars": "0f4ba3b7aba402b74c0a9407967206cf7637c67542025e8f7007015f668b1627",
    "DuckDB": "e04cb56a84868c5b54571be410bfb91ce04634e089870d926a7eb25195c923d5",
    "DataFusion": "8efbfa14f51f58e5ccbc3bfe565e821c180f4dd5317edac60d788e11220b0427",
}
ORIGINAL = "161747e0b59ca3e555aae82e0d5b7a660ce0605513f0c5f37189b75e6665e784"


def verified_answers(root):
    path = root / "answers.json"
    if digest(path) != ANSWERS:
        raise ValueError("unexpected reference answers")
    return strict_json(path.read_bytes())


def verified_cast(records, answers):
    """Check the exact local ShardLoom convention before counting its duration."""
    monthly, = [r for r in records if r["case"]["case"] == "monthly_like"]
    case, row = monthly["case"], monthly["observation"]
    if (case["profile"] != "uniform" or row["status"] != "returned"
            or row["answer"] != answers["uniform"]["monthly_like"]):
        raise ValueError("unverified ShardLoom truncating cast")
    # replay() has validated all clock fields, resource evidence and the answer.
    return {k: row[k] for k in ("declaration_ns", "collect_ns", "arrow_export_ns", "sql_to_arrow_ns")} | {
        "engine_ns": int(row["fields"]["native_query_execution_nanos"])}


def load_run(folder, packet, answers):
    finish = strict_json((folder / "finished.json").read_bytes())
    for name in ("admission.json", "records.jsonl"):
        if digest(folder / name) != finish["files"][name]:
            raise ValueError("modified replay receipt")
    seal = strict_json((folder / "admission.json").read_bytes())
    check_seal(packet, seal)
    records = [strict_json(line) for line in (folder / "records.jsonl").read_bytes().splitlines()]
    receipt = digest(folder / "finished.json")
    if receipt == FIRST.get(seal["engine"]):
        original = seal["comparison"]["protocol"]
        if original["answers"] != ORIGINAL or answers["tpch"]["q19"] != [[2666803.5307]]:
            raise ValueError("unexpected Q19 correction")
        previous = {**answers, "tpch": {**answers["tpch"], "q19": [[2596516.4289]]}}
        encoded = json.dumps(previous, separators=(",", ":"), sort_keys=True, allow_nan=False)
        if hashlib.sha256(encoded.encode()).hexdigest() != ORIGINAL:
            raise ValueError("other answers changed")
        # Only the answer hash and the file declaring it changed in this measurement boundary.
        original["answers"] = ANSWERS
        programs = seal["comparison"]["programs"]
        manifest, = [p for p in programs if p.endswith("/overall_workload/packet.py")]
        if programs[manifest] != "af4c6d717bd3cdd9acf902e80345bfd791f543c98017b3c90c67d695941414e8":
            raise ValueError("unexpected original packet")
        programs[manifest] = "b36e428387f050e9892fbc7f0c6b64ff8216e1207d934bc6282df81f8a226637"
    result = replay(packet, answers, dict(**seal, **finish, records=records))
    result["receipt_sha256"] = receipt
    if "vortex" in seal:
        result["manifest_sha256"] = seal["manifest_sha256"]
    if seal["engine"] == "ShardLoom":
        monthly, = [r for r in records if r["case"]["case"] == "monthly_like"]
        if monthly["observation"]["status"] == "returned":
            result["verified_cast"] = verified_cast(records, answers)
    return result
