# SPDX-License-Identifier: Apache-2.0
"""Negative controls for saved inputs, framing, projections and nested segments."""
import copy
import gzip
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

if __package__:
    from .test_query_surface_format_evidence import ROOT, scoped_verifier
else:
    from test_query_surface_format_evidence import ROOT, scoped_verifier


work = SimpleNamespace(**scoped_verifier(ROOT / "input-work/verify_work.py"))


def blob(value):
    assert len(value) < 64
    return bytes([len(value) * 2]) + value


def fixture():
    sync = b"ShardLoomFixture"
    schema = b'{"fields":[{"name":"a","type":"long"}]}'
    header = (b"Obj\x01\x04" + blob(b"avro.codec") + blob(b"snappy")
              + blob(b"avro.schema") + blob(schema) + b"\0" + sync)
    # A one-byte Snappy literal and a four-byte placeholder checksum.
    return header + b"\x02\x0e\x01\x00\x00" + bytes(4) + sync


def source(payload):
    return dict(rows=1, bytes=len(payload), sha256=hashlib.sha256(payload).hexdigest())


class InputWork(unittest.TestCase):
    def test_framing_covers_complete_blocks_and_checks_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "source.avro"
            data = fixture()
            path.write_bytes(data)
            self.assertEqual(work.framing(path, source(data)), {
                "field_count": 1, "header_read": len(data), "data": 25, "rows": 1,
                "blocks": 1, "snappy_bytes": 3, "decoded_bytes": 1,
                "framing_bytes": 18, "checksum_bytes": 4,
            })
            with self.assertRaises(ValueError):
                work.framing(path, source(data[:-1] + b"x"))
            for broken in (b"x" + data[1:], data[:-1], data[:-1] + b"x",
                           data[:-25] + b"\x80" * 10, data[:-23] + b"\xff" * 5 + data[-18:]):
                with self.subTest(suffix=broken[-20:]), self.assertRaises(ValueError):
                    path.write_bytes(broken)
                    work.framing(path, source(broken))

    def test_inventory_requires_unique_segments_and_exact_offsets(self):
        node = dict(physical_child_path=["offsets"], rows=4,
                    encoding_id="vortex.primitive", dtype="u32")
        first = dict(column_path=["items"], auxiliary_path=[], segment_id=1, rows=3,
                     stored_array_nodes=[node], segment_bytes=27)
        totals = dict(column_path=["items"], auxiliary_path=[],
                      referenced_segment_bytes_non_additive=54)
        second = copy.deepcopy(first)
        second["segment_id"] = 2
        inventory = dict(flat_references=[first, second], columns=[totals])

        def observed():
            return work.offsets(inventory, "items", ["offsets"])

        self.assertEqual(observed(), dict(chunks=2, rows=6, offset_type="u32", segment_bytes=54))
        for target, key, invalid in ((node, "dtype", "u64"), (node, "rows", 3),
                                     (second, "segment_id", 1), (second, "segment_bytes", 28)):
            original = target[key]
            with self.subTest(key=key), self.assertRaises(ValueError):
                target[key] = invalid
                observed()
            target[key] = original

    def test_empty_build_needs_the_native_probe_evidence(self):
        trace = dict(rows_decoded="499", data_read_bytes="8169",
                     metadata_read_bytes="16384", data_read_requests="1")
        observed = dict(seq=238)
        with tempfile.TemporaryDirectory() as directory:
            def store(pushed):
                fields = {"native_source_demand_" + k: v
                          for k, v in dict(trace, sources="2", formats="avro").items()}
                fields["local_primitive_native_io_join_work_json"] = json.dumps(
                    dict(direct_aggregate=dict(probe_filters_pushed=pushed, match_rows=0)))
                body = json.dumps(dict(observation=dict(fields=fields)))
                packed = gzip.compress(json.dumps({"files": {
                    "one.stdout.json": {"utf8": body}}}).encode())
                (Path(directory) / "avro-0238.json.gz").write_bytes(packed)
                observed["packet_sha256"] = hashlib.sha256(packed).hexdigest()

            store(1)
            work.empty_probe(Path(directory), observed, trace)
            with self.assertRaisesRegex(ValueError, "counters"):
                work.empty_probe(Path(directory), observed, dict(trace, rows_decoded="498"))
            store(0)
            with self.assertRaisesRegex(ValueError, "empty probe"):
                work.empty_probe(Path(directory), observed, trace)
            observed["packet_sha256"] = "0" * 64
            with self.assertRaisesRegex(ValueError, "identity"):
                work.empty_probe(Path(directory), observed, trace)

    def test_replay_binds_each_request_to_its_physical_source(self):
        replay = work.reconcile()
        avro = work.Comparison(work.verify_avro.HERE, "avro", work.verify_avro.PAIR)
        _, traces = avro.reader_traces(work.verify_avro.HERE)
        for key, invalid in (("seq", "1"), ("projected_columns", "999"),
                             ("row_groups_total", "987654"), ("available_columns", "1")):
            altered = copy.deepcopy(traces)
            altered[0][key] = invalid
            with self.subTest(key=key), self.assertRaises(ValueError):
                work.avro_work(avro, altered, replay["avro"], None)
