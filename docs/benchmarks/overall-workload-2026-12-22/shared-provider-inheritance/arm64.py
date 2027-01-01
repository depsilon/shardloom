"""Static inspection only. Each range is one symbol in the actual release extension."""

import hashlib
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

if not __debug__:
    raise RuntimeError("Run with assertions enabled")
binary = Path(sys.argv[1])


def run(*args):
    return subprocess.check_output(["xcrun", *args, str(binary)], text=True)


assert "arm64" in subprocess.check_output(["file", str(binary)], text=True)
with binary.open("rb") as fh:
    sha = hashlib.file_digest(fh, "sha256").hexdigest()
text = {}
for line in run("llvm-nm", "--numeric-sort", "--demangle").splitlines():
    m = re.fullmatch(r"([a-f0-9]+) [tT] (.+)", line)
    if m:
        text[int(m[1], 16)] = m[2]
imports = {}
for line in run("llvm-objdump", "--macho", "--indirect-symbols").splitlines():
    m = re.match(r"0x([a-f0-9]+)\s+\d+\s+(\S+)", line)
    if m:
        imports[int(m[1], 16)] = m[2]
focus = {
    "integer": ("::native_relational_aggregate::State>::add_integer_batch",),
    "codes": ("::integer_blocks::SignedReduction>::codes::<false, u32, i64,", "::resident<false>"),
    "codes_extrema": (
        "::integer_blocks::SignedReduction>::codes::<true, u32, i64,",
        "::resident<true>",
    ),
    "decimal": ("::native_relational_expression::decimal::binary",),
    "decimal_literal": ("::decimal::Arithmetic>::emit::", "::decimal::with_literal::"),
    "operand": ("::native_relational_expression::decimal::Operand>::read",),
    "hash": ("::native_relational_keys::KeyColumn>::hash_into",),
    "lookup": (
        "::native_relational_index::RowIndex>::find_with_controls::",
        "::native_relational_join::Join>::lookup<",
        "native_relational_batch::Batch>",
    ),
    "validity": ("vortex_array::validity::Validity>::execute_mask",),
    "selection": ("::native_relational_keys::selected_dictionary::copy_codes::<u32>",),
    "predicate": (
        "::native_relational_expression::predicate_block::Recipe>::compare_column_literal",
    ),
    "dictionary": ("vortex_arrow::executor::dictionary::DictRows>::decode",),
    "page": (
        "::integer_pages::values::Values as parquet::column::reader::decoder::ColumnValueDecoder>::read",
    ),
    "copy": ("::native_relational_batch::dictionary_gather::Selection>::copy_codes",),
}
addresses = sorted(text)
report = {
    "sha256": sha,
    "arch": "arm64",
    "symbols": {},
    "muloti": [label for label in [*text.values(), *imports.values()] if "muloti4" in label],
}
for key, patterns in focus.items():
    hits = [i for i, addr in enumerate(addresses) if all(pat in text[addr] for pat in patterns)]
    if not hits:
        report["symbols"][key] = None
        continue
    i = hits[0]
    start, end = addresses[i : i + 2]
    assert 0 < end - start < 512 * 1024
    dis = run("llvm-objdump", "-d", "--start-address=" + str(start), "--stop-address=" + str(end))
    instructions = []
    for line in dis.splitlines():
        m = re.fullmatch(r"\s*([a-f0-9]+):\s+[a-f0-9]{8}\s+(\S+)\s*(.*)", line)
        if m:
            instructions.append((int(m[1], 16), m[2], m[3].split(" <")[0]))
    assert instructions and len(instructions) == (end - start) // 4, key
    counts = Counter(op for _, op, args in instructions)
    direct = Counter()
    for _, op, args in instructions:
        if op == "bl":
            dest = int(args.split()[0], 16)
            direct[text.get(dest, imports.get(dest, hex(dest)))] += 1
    sites = {}
    for name, pattern in [
        ("mul", "muloti4"),
        ("copies", "memcpy|memmove"),
        ("bounds", "bounds_check|slice_index|slice_end|slice_start|slice_order_fail"),
        ("operand", "decimal::Operand>::read"),
    ]:
        sites[name] = sum(count for label, count in direct.items() if re.search(pattern, label))
    report["symbols"][key] = dict(
        start=hex(start),
        end=hex(end),
        name=text[start],
        matched=len(hits),
        instructions=len(instructions),
        calls=direct,
        sites=sites,
        stack=sum(
            ("[" + "sp" in args) and op.startswith(("ld", "st")) for _, op, args in instructions
        ),
        branches=sum(
            op.startswith("b.") or op in ("cbz", "cbnz", "tbz", "tbnz")
            for _, op, args in instructions
        ),
        simd_lanes=sum(
            bool(re.search(r"\bv[0-9]+\.[0-9]+[bhsd]", args)) for _, op, args in instructions
        ),
        ops={
            op: counts[op]
            for op in (
                "mul",
                "smulh",
                "umulh",
                "madd",
                "adds",
                "adc",
                "adcs",
                "bl",
                "blr",
                "ldp",
                "stp",
                "cnt",
                "addv",
                "saddlv",
                "uaddlv",
                "saddlp",
                "and",
                "eor",
                "rev",
                "rbit",
                "clz",
            )
        },
        math=[
            (hex(addr), op, args)
            for addr, op, args in instructions
            if op in ("mul", "smulh", "umulh", "madd")
        ],
    )
print(json.dumps(report))
