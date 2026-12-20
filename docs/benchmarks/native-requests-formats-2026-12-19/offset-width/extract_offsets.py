# SPDX-License-Identifier: Apache-2.0
"""Extract stored offsets from the native inventory example. Never run a query."""
import argparse
import csv
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "input-work"))
from verify_work import nested


def extract(directory):
    for name, source in (
        ("old", HERE.parent / "first-use/candidate/sources.csv"),
        ("new", HERE / "direct-sources.csv"),
        ("control", HERE / "control-ingest.csv"),
        ("candidate", HERE / "candidate-ingest.csv"),
    ):
        direct = name in ("old", "new")
        origin = "direct" if direct else "prepared"
        with source.open(encoding="utf8", newline="") as handle:
            for r in csv.DictReader(handle):
                if r["table"] != "fact" or (direct and r["format"] != "direct-vortex"):
                    continue
                path = directory / f"{name}-{r['profile']}-{origin}.json"
                data = nested(path, r["sha256" if direct else "file_sha256"])
                yield dict(origin=origin, side="control" if name in ("old", "control") else "candidate",
                           profile=r["profile"], sha256=data["sha256"], file_bytes=data["file_bytes"],
                           **{field + "_" + k: v for field in ("items", "detail")
                              for k, v in data[field].items()},
                           ranked_segments=data["ranked_segments"], ranked_bytes=data["ranked_bytes"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    rows = list(extract(parser.parse_args().directory))
    if len(rows) != 16:
        raise ValueError("expected four fact files per origin and build")
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
