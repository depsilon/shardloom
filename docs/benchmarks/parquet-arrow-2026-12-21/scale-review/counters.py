# SPDX-License-Identifier: Apache-2.0
"""Extract work counters from existing sealed runs. Does not execute any query."""

import argparse
import hashlib
import json
from pathlib import Path
import re

SIZES = ("1000000", "5000000")
SCANS = ("selective_filter", "broad_filter", "inner_join", "string_filter", "top_k", "string_distinct")
FIELDS = ("native_input_batches", "native_input_ordering_rows_detached",
          "native_input_ordering_batches_detached", "native_input_parquet_key_filter_rows_decoded",
          "native_input_parquet_key_filter_rows_selected", "native_input_parquet_payload_rows_decoded",
          "native_source_ranked_sources", "native_input_columnar_buffer_bytes_copied")
TEXT = ("batches", "logical_rows", "dictionary_batches", "no_dictionary_batches",
        "no_reduction_batches", "row_kernel_calls", "dictionary_kernel_calls")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def extract(root, packets, study):
    folder = root / study
    packet = json.loads((packets / study / "scale.json").read_bytes())
    completion = folder / "finished.json"
    if digest(completion) != packet["completion_sha256"]:
        raise ValueError("run seal differs")
    result = {}
    for size in SIZES:
        file = folder / f"{size}-ShardLoom.stdout.json"
        sha = digest(file)
        if sha != json.loads(completion.read_bytes())["hashes"][file.name]:
            raise ValueError("raw results changed")
        results = {}
        for line, saved in zip(file.read_bytes().splitlines(), packet["results"][size]["ShardLoom"], strict=True):
            raw = json.loads(line)
            if (any(raw[k] != v for k, v in saved.items() if k != "fields")
                    or any(raw["fields"].get(k) != v for k, v in saved["fields"].items())
                    or saved["status"] != "passed"):
                raise ValueError("wrong request, result or clock")
            q = raw["query"]
            if q not in SCANS:
                continue
            fields = raw["fields"]
            rows = {k: int(fields[k]) for k in FIELDS}
            if q == "top_k":
                for key in ("prefix_batches", "prefix_rows_validated", "payload_buffer_bytes_copied"):
                    name = "native_input_ordering_" + key
                    rows[name] = int(fields[name])
            if q == "string_filter":
                proof = fields["local_primitive_native_io_pushdown_proof_basis"]
                for name in TEXT:
                    k = "dictionary_text_" + name
                    matches = re.findall(r"\b" + k + r"=(\d+)\b", proof)
                    if len(matches) > 1:
                        raise ValueError("ambiguous dictionary counter")
                    rows[k] = int(matches[0]) if matches else None
            results[q] = rows
        if set(results) != set(SCANS):
            raise ValueError("missing scan evidence")
        result[size] = {"sha256": sha, "queries": results}
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("comparison", type=Path, help="Original comparison directory with sealed stdout files")
    parser.add_argument("--packets", type=Path, default=Path(__file__).resolve().parent.parent)
    parser.add_argument("--studies", nargs="+", default=["ranked-key-sweep", "covered-domains", "borrowed-text-predicate"])
    args = parser.parse_args()
    print(json.dumps({study: extract(args.comparison, args.packets, study) for study in args.studies},
                     indent=2, sort_keys=True))
