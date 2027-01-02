# SPDX-License-Identifier: Apache-2.0
"""Count pre-group rows independently of the four development readers."""

from collections import Counter
from datetime import date


DIRECT_CASES = frozenset(("q03", "q05", "q09", "q10", "q18"))


FILTER_FIELDS = (
    "considered", "probe", "build", "after_match", "unproved_probe", "unproved_build_text",
    "unproved_build_other", "unproved_build_filter",
)
DICTIONARY_FIELDS = (
    "dictionary_build_inputs", "dictionary_build_selected", "dictionary_build_labels",
    "dictionary_build_declined",
)
SEALED_FIELDS = (
    "sealed_build_inputs", "sealed_build_selected", "sealed_probe", "sealed_intervals",
    "forwarded_probe", "membership_inputs", "membership_selected",
    "checked_build_inputs", "checked_build_selected",
)


PRODUCT_FIELDS = (
    "graphs", "candidates", "changed", "greedy_build_rows", "estimated_build_rows",
    "greedy_build_bytes", "estimated_build_bytes", "greedy_probes", "estimated_probes",
)


def check_product_search(search):
    """Check the binder's estimates independently of actual join populations."""
    if (not isinstance(search, dict) or search.keys() != set(PRODUCT_FIELDS)
            or any(type(n) is not int or not 0 <= n < 2**64 for n in search.values())):
        raise ValueError("missing or invalid product search observations")
    graphs, candidates, changed, rows, new_rows, size, new_size, probes, new_probes = (
        search[k] for k in PRODUCT_FIELDS
    )
    if (not changed and (rows, size, probes) != (new_rows, new_size, new_probes)
            or changed > graphs or not graphs <= candidates <= 720 * graphs
            or new_size > size or (not graphs and any(search.values()))
            or min(rows, new_rows, size, new_size, probes, new_probes) < 2 * graphs):
        raise ValueError("inconsistent connected product decisions")


PROBE_FIELDS = (
    "membership_rows", "directory_rows", "signed_summary_rows", "index_rows",
    "matched_rows", "pipeline_rows", "short_range", "unfinished", "summary",
    "shape", "index", "representation", "sparse_prefix",
)
LOOKUP_FIELDS = (
    "directory_lookups", "ordinal_lookups", "sealed_hash_lookups",
    "sealed_hash_rejections", "pipeline_heads", "pipeline_lookups",
)


def check_probes(probes, count, *, legacy=False):
    """Keep equality dispatch and actual sealed-index operations separate."""
    fields = PROBE_FIELDS if legacy else PROBE_FIELDS + LOOKUP_FIELDS
    if (not isinstance(probes, dict) or probes.keys() != set(fields)
            or any(type(n) is not int or not 0 <= n < 2**64 for n in probes.values())
            or type(count) is not int or not 0 <= count < 2**64):
        raise ValueError("missing or invalid probe observations")
    if (sum(probes[k] for k in PROBE_FIELDS[:4]) != count or probes["matched_rows"] > count
            or probes["pipeline_rows"] > probes["index_rows"]):
        raise ValueError("unaccounted equality probe dispatch")
    if legacy:
        return
    # A speculative head reads controls before the Bloom test. Only
    # surviving candidates enter the ordinary sealed lookup. A domain
    # mapping can also consult a directory without emitting a probe row.
    head, hits = probes["pipeline_heads"], probes["pipeline_lookups"]
    if (hits > head or hits > probes["sealed_hash_lookups"]
            or head - hits > probes["sealed_hash_rejections"]):
        raise ValueError("impossible sealed lookahead counts")


POSITION_FIELDS = (
    "position_restriction_inputs", "position_restriction_rows",
    "position_membership_probes", "position_membership_rows", "position_writes_avoided",
)


def check_positions(counts, *, legacy=False):
    """Count screened matches independently of buffered coordinates."""
    fields = POSITION_FIELDS[:-1] if legacy else POSITION_FIELDS
    if (not isinstance(counts, dict)
            or any(type(counts.get(k)) is not int or not 0 <= counts[k] < 2**64 for k in fields)
            or (legacy and "position_writes_avoided" in counts)):
        raise ValueError("missing or invalid position evidence")
    seen, kept, probes, hits = (counts[k] for k in fields[:4])
    if kept > seen or hits > probes or (not legacy and counts["position_writes_avoided"] > seen - kept):
        raise ValueError("impossible position evidence")


def check_join_filters(bindings, *, legacy=False):
    """5D predates the dictionary and sealed build counters. Never fill absent observations with zeros."""
    required = FILTER_FIELDS if legacy else FILTER_FIELDS + DICTIONARY_FIELDS + SEALED_FIELDS
    if not isinstance(bindings, dict) or bindings.keys() != set(required):
        raise ValueError("incomplete or unexpected join filter counters")
    if any(type(n) is not int or not 0 <= n < 2**64 for n in bindings.values()):
        raise ValueError("invalid join filter population")
    if sum(bindings[name] for name in (
        "unproved_probe", "unproved_build_text", "unproved_build_other"
    )) > bindings["considered"]:
        raise ValueError("a join reported multiple first proof failures")
    if not bindings["after_match"] <= bindings["unproved_build_filter"] <= bindings["considered"]:
        raise ValueError("a restricted output has no missing build filter proof")
    if legacy:
        return
    rows, kept, labels, declined = (bindings[name] for name in DICTIONARY_FIELDS)
    # Each delivered row can reference at most one label in each of four
    # inferred domains. Weak selections keep the original page intact.
    if kept > rows or labels > 4 * rows or ((rows or declined) and not bindings["unproved_build_filter"]):
        raise ValueError("inconsistent dictionary build coverage")
    (inputs, selected, mapped, intervals, forwarded, visited, accepted,
     checked, retained) = (bindings[name] for name in SEALED_FIELDS)
    # Only selective, validated builds lend their selection. A newly mapped
    # restriction must reach a probe. Captured inputs can retain prior mappings
    # without forwarding them. Membership also runs on build-side batches.
    if (2 * selected > inputs or accepted > visited
            or 2 * retained > checked or checked > visited or retained > accepted
            or checked - retained > visited - accepted
            or (checked and not bindings["unproved_build_filter"])
            or intervals > bindings["after_match"]
            or not mapped <= forwarded <= bindings["probe"] + mapped
            or (inputs and not bindings["after_match"])
            or ((intervals or mapped) and not inputs)):
        raise ValueError("inconsistent sealed join coverage")


def check_contributions(kind, name, work, expected):
    """Require complete lending with no parallel assembled-join consumer."""
    label = f"{kind} {name}"
    prefix = "join_direct_aggregate_"
    if type(expected) is not int or expected <= 0 or work[prefix + "aggregate_rows"] != expected:
        raise ValueError(f"{label} incomplete direct aggregate population, expected {expected}")
    if (work[prefix + "match_rows"] < expected or work[prefix + "source_batches_direct"] <= 0
            or work[prefix + "source_batches_declined"] != 0):
        raise ValueError(f"{label} did not lend all eligible match batches")
    if "completed" in work:
        if work["completed"]["counts"]["ordinary_join_rows"] != 0:
            raise ValueError(f"{label} also assembled ordinary joined rows")
        if any(stage["input_rows"] for stage in work["completed"]["ordinary_stages"]):
            raise ValueError(f"{label} also probed an assembled chain")


def _rows(files, name, *columns):
    from pyarrow.parquet import ParquetFile

    path, _, expected = files[name]
    seen = 0
    with ParquetFile(path) as source:
        for batch in source.iter_batches(columns=list(columns), batch_size=32_768,
                                         use_threads=False):
            seen += batch.num_rows
            yield from zip(*(batch.column(i).to_pylist() for i in range(len(columns))), strict=True)
    if seen != expected:
        raise ValueError(f"{name} has an incomplete reference population")


def contribution_rows(files):
    """Count the inputs to grouping before ordering, aggregation or LIMIT.

    These five shapes use the independent eight-table corpus. An order
    contributes once per matching line and matching dimension combination.
    Membership in the quantity subquery contributes at most once per order.
    """
    regions = Counter(key for key, name in _rows(files, "region", "r_regionkey", "r_name")
                      if key is not None and name == "ASIA")
    nations, asia = Counter(), Counter()
    for nation, region in _rows(files, "nation", "n_nationkey", "n_regionkey"):
        if nation is not None:
            nations[nation] += 1
            if region in regions:
                asia[nation] += regions[region]
    # Profit joins on both partsupp fields. Duplicate keys multiply,
    # while a NULL join field can never match a NULL on the other side.
    green = Counter(part for part, name in _rows(files, "part", "p_partkey", "p_name")
                    if part is not None and name is not None and "green" in name)
    suppliers, local_suppliers = Counter(), Counter()
    for supplier, nation in _rows(files, "supplier", "s_suppkey", "s_nationkey"):
        if supplier is not None and nation in nations:
            suppliers[supplier] += nations[nation]
            if nation in asia:
                local_suppliers[supplier, nation] += asia[nation]
    supplies = Counter()
    for part, supplier in _rows(files, "partsupp", "ps_partkey", "ps_suppkey"):
        if part in green and supplier in suppliers:
            supplies[part, supplier] += green[part] * suppliers[supplier]

    customers, building, with_nation = Counter(), Counter(), Counter()
    local_customers = {}
    for customer, market, nation in _rows(
            files, "customer", "c_custkey", "c_mktsegment", "c_nationkey"):
        if customer is not None:
            customers[customer] += 1
            if market == "BUILDING":
                building[customer] += 1
            with_nation[customer] += nations[nation]
            if nation in asia:
                local_customers.setdefault(customer, Counter())[nation] += 1

    cutoff = date(1995, 3, 15)
    start, end = date(1993, 10, 1), date(1994, 1, 1)
    before, quarter, joined, orders = Counter(), Counter(), Counter(), Counter()
    local_orders = {}
    for order, customer, placed in _rows(files, "orders", "o_orderkey", "o_custkey", "o_orderdate"):
        if order is None:
            continue
        # Profit uses the order even when no customer row matches.
        orders[order] += 1
        if customer not in customers:
            continue
        joined[order] += customers[customer]
        if placed is not None and placed < cutoff and customer in building:
            before[order] += building[customer]
        if placed is not None and start <= placed < end:
            quarter[order] += with_nation[customer]
        if placed is not None and placed.year == 1994 and customer in local_customers:
            local_orders.setdefault(order, Counter()).update(local_customers[customer])

    shipped = local = profit = returned = 0
    quantity, lines = Counter(), Counter()
    for order, sent, flag, amount, part, supplier in _rows(
            files, "lineitem", "l_orderkey", "l_shipdate", "l_returnflag", "l_quantity",
            "l_partkey", "l_suppkey"):
        if order is None:
            continue
        # The customer and supplier must share the same nation. The
        # region and nation multiplicities were counted on the supplier side.
        if order in local_orders:
            for nation, count in local_orders[order].items():
                local += count * local_suppliers[supplier, nation]
        if part in green:
            profit += orders[order] * supplies[part, supplier]
        if sent is not None and sent > cutoff:
            shipped += before[order]
        if flag == "R":
            returned += quarter[order]
        if order in joined:
            lines[order] += 1
            if amount is not None:
                quantity[order] += amount
    large = sum(joined[order] * lines[order] for order, total in quantity.items() if total > 300)
    return {"q03": shipped, "q05": local, "q09": profit, "q10": returned, "q18": large}
