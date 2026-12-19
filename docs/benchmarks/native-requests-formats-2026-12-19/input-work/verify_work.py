# SPDX-License-Identifier: Apache-2.0
"""Reconcile saved reader counters with framing and stored array inventories. No queries."""
import argparse
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
for directory in ("avro-blocks", "direct-dictionary"):
    sys.path.insert(0, str(ROOT / directory))
import verify_avro
import verify_direct
from verify_scoped import Comparison

PROFILES = ("small", "shuffled", "million", "scale")
# Requested by the frozen rank_hidden_payload case, including its hidden sort key.
WIDE = {"row_id", "signed_value", "amount", "category", "flag", "items", "event_time"}
DIGEST = "aa36ab7d6feba811b18a35ae77c4682a9d3f5a2cfbd3281e6ceb1fbc6a6534c6"


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def unsigned(data, start, limit=10):
    value = 0
    for index, byte in enumerate(data[start:start + limit]):
        value |= (byte & 127) << (7 * index)
        if byte < 128:
            require(value < (1 << (64 if limit == 10 else 32)), "integer overflow")
            return value, start + index + 1
    raise ValueError("truncated integer")


def number(data, start):
    n, end = unsigned(data, start)
    return (n >> 1) ^ -(n & 1), end


def blob(data, start):
    size, i = number(data, start)
    require(0 <= size <= len(data) - i, "invalid metadata size")
    return data[i:i + size], i + size


def framing(path, source):
    """Only the pinned, single-schema Snappy fixtures. No record decoding or checksum claims."""
    size = path.stat().st_size
    with path.open("rb") as stream:
        require(size == int(source["bytes"]), path)
        digest = hashlib.sha256()
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
        require(digest.hexdigest() == source["sha256"], path)
        stream.seek(0)
        prefix = stream.read(8192)
        require(prefix[:4] == b"Obj\x01", "invalid object container")
        metadata, offset = {}, 4
        while True:
            count, offset = number(prefix, offset)
            if not count:
                break
            require(0 < count <= len(prefix), "unexpected fixture map block")
            for _ in range(count):
                key, offset = blob(prefix, offset)
                require(key not in metadata, "duplicate header key")
                metadata[key], offset = blob(prefix, offset)
        require(metadata[b"avro.codec"] == b"snappy", "codec changed")
        fields = json.loads(metadata[b"avro.schema"])["fields"]
        sync = prefix[offset:offset + 16]
        require(sync == b"ShardLoomFixture", "sync changed")
        offset += 16
        result = Counter(field_count=len(fields), header_read=len(prefix), data=size - offset)
        while offset < size:
            stream.seek(offset)
            probe = stream.read(25)
            rows, pos = number(probe, 0)
            wire, pos = number(probe, pos)
            length, end = unsigned(probe, pos, 5)
            require(0 < rows and 0 < length and end - pos < wire - 4, "invalid block")
            offset += pos + wire + 16
            require(offset <= size, "block exceeds file")
            stream.seek(offset - 16)
            require(stream.read(16) == sync, "sync mismatch")
            result.update(rows=rows, blocks=1, snappy_bytes=wire - 4, decoded_bytes=length,
                          framing_bytes=pos + 16, checksum_bytes=4)
        require(offset == size and result["rows"] == int(source["rows"]), "uncovered source rows")
        require(result["data"] == sum(result[k] for k in
                ("snappy_bytes", "framing_bytes", "checksum_bytes")), "payload reconciliation")
        return dict(result)


def offsets(path, column, child):
    leaves = [leaf for leaf in path["flat_references"] if leaf["column_path"] == [column]
              and not leaf["auxiliary_path"]]
    widths = set()
    for leaf in leaves:
        node, = [n for n in leaf["stored_array_nodes"] if n["physical_child_path"] == child]
        require(node["encoding_id"] == "vortex.primitive" and node["rows"] == leaf["rows"] + 1,
                "unrecognized nested offsets")
        widths.add(node["dtype"])
    width, = widths
    require(len({leaf["segment_id"] for leaf in leaves}) == len(leaves), "repeated segment")
    info, = [entry for entry in path["columns"]
             if entry["column_path"] == [column] and not entry["auxiliary_path"]]
    size = sum(leaf["segment_bytes"] for leaf in leaves)
    require(size == info["referenced_segment_bytes_non_additive"], "segment total")
    return dict(offset_type=width, chunks=len(leaves), rows=sum(leaf["rows"] for leaf in leaves),
                segment_bytes=size)


def nested(path, expected):
    inventory = json.loads(path.read_bytes())
    require(inventory["artifact"]["sha256"] == "sha256:" + expected, "file identity")
    ranked = [leaf for leaf in inventory["flat_references"] if len(leaf["column_path"]) == 1
              and leaf["column_path"][0] in WIDE and leaf["auxiliary_path"] in ([], ["values"])]
    require({leaf["column_path"][0] for leaf in ranked} == WIDE and
            len({leaf["segment_id"] for leaf in ranked}) == len(ranked), "ranked references")
    return dict(sha256=expected, file_bytes=inventory["artifact"]["bytes"],
                items=offsets(inventory, "items", ["offsets"]),
                detail=offsets(inventory, "detail", ["label", "offsets"]),
                ranked_segments=len(ranked), ranked_bytes=sum(leaf["segment_bytes"] for leaf in ranked))


def empty_probe(directory, observed, trace):
    path = directory / f'avro-{int(observed["seq"]):04}.json.gz'
    packed = path.read_bytes()
    require(hashlib.sha256(packed).hexdigest() == observed["packet_sha256"], "packet identity")
    packet = json.loads(gzip.decompress(packed))
    fields = json.loads(packet["files"]["one.stdout.json"]["utf8"])["observation"]["fields"]
    demand = "native_source_demand_"
    require(fields[demand + "sources"] == "2" and fields[demand + "formats"] == "avro"
            and all(fields[demand + key] == trace[key] for key in
                    ("rows_decoded", "data_read_bytes", "metadata_read_bytes", "data_read_requests")),
            "empty build counters differ")
    work = json.loads(fields["local_primitive_native_io_join_work_json"])["direct_aggregate"]
    require(work["probe_filters_pushed"] == 1 and work["match_rows"] == 0, "empty probe")


def avro_work(pair, traces, files, packets):
    flat, all_inputs = Counter(), Counter()
    empty = []
    for observed, trace in zip(pair.observations, traces, strict=True):
        require(observed["seq"] == trace["seq"], "wrong request")
        recipe = pair.recipe["queries"][observed["query"]]
        opened = [files[observed["profile"]][key] for key in recipe["sources"]]
        require(sum(f["field_count"] for f in opened) == int(trace["available_columns"]),
                "declared schema differs")
        read = opened
        if recipe.get("cell", {}).get("build") == "empty":
            require(recipe["sources"] == ["entities", "fact"] and observed["rows"] == "0",
                    "unexpected empty build")
            if packets is not None:
                empty_probe(packets, observed, trace)
            empty.append(int(observed["seq"]))
            read = opened[:1]
        totals = sum((Counter(f) for f in read), Counter())
        del totals["field_count"]
        totals["header_read"] = sum(f["header_read"] for f in opened)
        totals["probes"], remainder = divmod(
            int(observed["metadata_read_bytes"]) - totals["header_read"], 25)
        require(not remainder and 0 <= totals["probes"] <= totals["blocks"]
                and totals["rows"] == int(observed["rows_decoded"])
                and totals["data"] == int(observed["data_read_bytes"])
                and int(trace["row_groups_total"]) <= totals["probes"]
                and totals["blocks"] <= int(trace["input_batches"]), observed["seq"])
        totals.update(requests=1, batches=int(trace["input_batches"]),
                      reads=int(trace["data_read_requests"]), admitted=int(trace["row_groups_total"]))
        all_inputs.update(totals)
        if recipe["sources"] == ["fact"]:
            fields = int(trace["available_columns"])
            projected = int(trace["projected_columns"])
            require(0 <= projected <= fields, "projection")
            totals.update(positions=fields * totals["rows"],
                          unprojected=(fields - projected) * totals["rows"])
            flat.update(totals)
    require(empty == [238, 483, 728] and all_inputs["requests"] == 159 and flat["requests"] == 113,
            "incomplete coverage")
    return dict(all_requests=dict(all_inputs), fact_only=dict(flat), empty_build=empty)


def reconcile(avro_dir=None, inventory_dir=None, packets=None):
    avro = Comparison(verify_avro.HERE, "avro", verify_avro.PAIR)
    previous, traces = avro.reader_traces(verify_avro.HERE)
    verify_avro.check_batches(previous, traces)
    direct = Comparison(verify_direct.HERE, "direct-vortex", verify_direct.PAIR)
    old = [row for row in direct.saved("vortex.csv") if row["format"] == "vortex"]
    new = verify_direct.formats.rows(verify_direct.HERE / "vortex.csv", direct.pair["trace"])
    verify_direct.check_work(direct.main, direct.extra, direct.saved("source-workers.csv"),
                             old + new, direct.recipe)
    raw = None if avro_dir else json.loads(verify_direct.formats.checked(HERE / "inputs.json", DIGEST))
    files = {profile: {} for profile in PROFILES}
    for item in avro.new_files:
        profile, name = item["profile"], item["table"]
        values = (framing(avro_dir / profile / "avro" / (name + ".avro"), item) if avro_dir
                  else raw["avro"][profile][name])
        require(values["rows"] == int(item["rows"]), "wrong input")
        files[profile][name] = values
    require(sum(map(len, files.values())) == 20, "expected twenty Avro files")
    ranked = {}
    for profile in PROFILES:
        spec = direct.recipe["profiles"][profile]
        source, = [r for r in direct.new_files if r["profile"] == profile and r["table"] == "fact"]
        prepared, = spec["sha256"]["vortex"]["fact"]
        ranked[profile] = {}
        for origin, digest, records in (("direct", source["sha256"], new), ("prepared", prepared, old)):
            report = (nested(inventory_dir / f"nested-{profile}-{origin}.json", digest)
                      if inventory_dir else raw["vortex"][profile][origin])
            trace, = [r for r in records if r["profile"] == profile and r["query"] == "top_k"]
            require(report["sha256"] == digest and (origin != "direct" or
                    report["file_bytes"] == int(source["bytes"])), "fact inventory mismatch")
            for key in ("items", "detail"):
                require(report[key]["rows"] == spec["spec"]["fact_rows"]
                        and report[key]["chunks"] == int(trace["prefix_batches"])
                        and report[key]["offset_type"] == ("u64" if origin == "direct" else "i32"),
                        "unexpected nested layout")
            require(report["ranked_segments"] == int(trace["segment_requests"])
                    and report["ranked_bytes"] <= int(trace["completed_read_bytes"]),
                    "ranked segment inventory differs")
            ranked[profile][origin] = report
    result = dict(avro=files, work=avro_work(avro, traces, files, packets), vortex=ranked)
    if raw is not None:
        require(raw == result, "retained work differs")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--avro-inputs", type=Path)
    parser.add_argument("--inventories", type=Path)
    parser.add_argument("--avro-packets", type=Path)
    args = parser.parse_args()
    paths = (args.avro_inputs, args.inventories, args.avro_packets)
    require(all(paths) or not any(paths), "supply all three regeneration paths together")
    result = reconcile(*paths)
    print(json.dumps(result if args.avro_inputs else result["work"], indent=2, sort_keys=True))
