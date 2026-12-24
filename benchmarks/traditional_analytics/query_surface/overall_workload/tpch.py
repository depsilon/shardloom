# SPDX-License-Identifier: Apache-2.0
"""Independent answers for SF 0.83 from Parquet columns. No SQL or database engine.

Integer cents and hundredths stay exact through sums. Only final TPC-H ratios
and scaled results are converted to floats for the replay's tolerance check.
"""

from __future__ import annotations

from collections import Counter, defaultdict

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def vector(table, name):
    column = table[name]
    if column.null_count:
        raise ValueError("the scale fixture has no nullable inputs")
    if pa.types.is_decimal(column.type):
        if column.type.scale != 2:
            raise ValueError("expected decimal hundredths")
        column = pc.cast(pc.multiply(column, pa.scalar(100, pa.int8())), pa.int64())
    return column.to_numpy()


def lookup(keys, values):
    if len(keys) != len(np.unique(keys)):
        raise ValueError("nonunique dimension")
    out = np.empty(int(keys.max()) + 1, values.dtype)
    out[keys] = values
    return out


def scaled_sum(values, divisor):
    """SQL SUM distinguishes an empty selection from a nonempty sum of zero."""
    return values.sum() / divisor if len(values) else None


def sums(keys, values):
    unique, loc = np.unique(keys, return_inverse=True)
    out = np.zeros(len(unique), dtype=np.int64)
    np.add.at(out, loc, values)
    return unique, out


def between(dates, first, end):
    return (dates >= np.datetime64(first)) & (dates < np.datetime64(end))


def rows(table, key):
    return {r[key]: r for r in table.to_pylist()}


def pairs(keys, suppliers):
    return keys * 10000 + suppliers


def reference(folder, check):
    def read(name, cols=None):
        check()
        return pq.read_table(folder / (name + ".parquet"), columns=cols, use_threads=False)

    def line(name):
        return vector(read("lineitem", [name]), name)

    def is_text(name, value):
        return pc.equal(read("lineitem", [name])[name], value).to_numpy()

    def indexed(table, key, name):
        return lookup(vector(table, key), vector(table, name))

    regions = rows(read("region"), "r_regionkey")
    nations = rows(read("nation"), "n_nationkey")
    country = np.array([nations[i]["n_name"] for i in range(25)], dtype=object)
    region = np.array([regions[nations[i]["n_regionkey"]]["r_name"] for i in range(25)], dtype=object)
    suppliers = read("supplier")
    supplier = rows(suppliers, "s_suppkey")
    supply_country = indexed(suppliers, "s_suppkey", "s_nationkey")
    customers = read("customer")
    customer_country = indexed(customers, "c_custkey", "c_nationkey")
    customer_key = vector(customers, "c_custkey")
    parts = read("part")
    types = indexed(parts, "p_partkey", "p_type")
    brand = indexed(parts, "p_partkey", "p_brand")
    size = indexed(parts, "p_partkey", "p_size")
    container = indexed(parts, "p_partkey", "p_container")
    orders = read("orders", ["o_custkey", "o_orderkey", "o_orderdate", "o_orderpriority",
                             "o_orderstatus", "o_totalprice", "o_shippriority"])
    order = vector(orders, "o_orderkey")
    order_date = vector(orders, "o_orderdate")
    buyer = vector(orders, "o_custkey")
    priority = vector(orders, "o_orderpriority")
    quantity = line("l_quantity")
    amount = line("l_extendedprice")
    discount = line("l_discount")
    tax = line("l_tax")
    shipped = line("l_shipdate")
    placed = line("l_orderkey")
    supplier_id = line("l_suppkey")
    item = line("l_partkey")
    net = amount * (100 - discount)
    before = shipped <= np.datetime64("1998-09-02")
    q1 = []
    for flag in ("A", "N", "R"):
        flagged = before & is_text("l_returnflag", flag)
        for status in ("F", "O"):
            mask = flagged & is_text("l_linestatus", status)
            count = int(mask.sum())
            if count:
                qty, price = quantity[mask].sum() / 100, amount[mask].sum() / 100
                charge = (net[mask] * (100 + tax[mask])).sum() / 1_000_000
                q1.append([flag, status, qty, price, net[mask].sum() / 10000, charge,
                           qty / count, price / count, discount[mask].sum() / (100 * count), count])
    yield "q01", q1
    bridges = read("partsupp", ["ps_partkey", "ps_suppkey", "ps_supplycost", "ps_availqty"])
    ps_part = vector(bridges, "ps_partkey")
    ps_supp = vector(bridges, "ps_suppkey")
    cost = vector(bridges, "ps_supplycost")
    available = vector(bridges, "ps_availqty")
    brass = np.array([bool(t) and t.endswith("BRASS") for t in types])
    europe = region[supply_country[ps_supp]] == "EUROPE"
    candidates = np.flatnonzero(europe & (size[ps_part] == 15) & brass[ps_part])
    min_cost = np.full(len(types), np.iinfo(np.int64).max)
    np.minimum.at(min_cost, ps_part[candidates], cost[candidates])
    makers = indexed(parts, "p_partkey", "p_mfgr")
    q2 = []
    for i in candidates[cost[candidates] == min_cost[ps_part[candidates]]]:
        s = supplier[ps_supp[i]]
        q2.append([float(s["s_acctbal"]), s["s_name"], country[s["s_nationkey"]], ps_part[i],
                   makers[ps_part[i]], s["s_address"], s["s_phone"], s["s_comment"]])
    yield "q02", sorted(q2, key=lambda r: (-r[0], r[2], r[1], r[3]))[:100]
    order_index = lookup(order, np.arange(len(order)))[placed]
    if not np.array_equal(order[order_index], placed):
        raise ValueError("unmatched lineitem")
    segment = indexed(customers, "c_custkey", "c_mktsegment")
    cutoff = np.datetime64("1995-03-15")
    selected = (segment[buyer] == "BUILDING") & (order_date < cutoff)
    mask = selected[order_index] & (shipped > cutoff)
    k, revenue = sums(order_index[mask], net[mask])
    ship_priority = vector(orders, "o_shippriority")
    yield "q03", [[order[k[j]], revenue[j] / 10000, str(order_date[k[j]]), ship_priority[k[j]]]
                   for j in np.lexsort((order_date[k], -revenue))[:10]]
    commit, received = line("l_commitdate"), line("l_receiptdate")
    late = received > commit
    has_late = np.zeros(len(order), dtype=bool)
    has_late[order_index[late]] = True
    in_quarter = between(order_date, "1993-07-01", "1993-10-01")
    yield "q04", list(Counter(priority[in_quarter & has_late]).items())
    source = supply_country[supplier_id]
    dest = customer_country[buyer[order_index]]
    target = between(order_date, "1994-01-01", "1995-01-01") & (region[customer_country[buyer]] == "ASIA")
    mask = target[order_index] & (source == dest)
    yield "q05", [[country[i], value / 10000] for i, value in zip(*sums(source[mask], net[mask]))]
    year94 = between(shipped, "1994-01-01", "1995-01-01")
    mask = year94 & (discount >= 5) & (discount <= 7) & (quantity < 2400)
    yield "q06", [[scaled_sum(amount[mask] * discount[mask], 10000)]]
    which = np.flatnonzero(np.isin(country, ["FRANCE", "GERMANY"]))
    mask = (np.isin(source, which) & np.isin(dest, which) & (source != dest)
            & between(shipped, "1995-01-01", "1997-01-01"))
    code = source[mask] * 25 + dest[mask]
    year = shipped[mask].astype("datetime64[Y]").astype(int) + 1970
    yield "q07", [[country[c // 250000], country[(c // 10000) % 25], c % 10000, volume / 10000]
                   for c, volume in zip(*sums(code * 10000 + year, net[mask]))]
    selected = ((region[customer_country[buyer]] == "AMERICA")
                & between(order_date, "1995-01-01", "1997-01-01"))
    mask = selected[order_index] & (types == "ECONOMY ANODIZED STEEL")[item]
    idx = np.flatnonzero(mask)
    years = order_date[order_index[idx]].astype("datetime64[Y]").astype(int) + 1970
    q8 = []
    for year in np.unique(years):
        m = idx[years == year]
        q8.append([year, net[m[country[source[m]] == "BRAZIL"]].sum() / net[m].sum()])
    yield "q08", q8
    green = np.array(["green" in (s or "") for s in indexed(parts, "p_partkey", "p_name")])
    idx = np.flatnonzero(green[item])
    costs = dict(zip(pairs(ps_part, ps_supp).tolist(), cost.tolist()))
    unit = np.array([costs[v] for v in pairs(item[idx], supplier_id[idx])])
    years = order_date[order_index[idx]].astype("datetime64[Y]").astype(int) + 1970
    profit = net[idx] - unit * quantity[idx]
    yield "q09", [[country[c // 10000], c % 10000, value / 10000]
                   for c, value in zip(*sums(source[idx] * 10000 + years, profit))]
    del costs
    mask = between(order_date, "1993-10-01", "1994-01-01")[order_index] & is_text("l_returnflag", "R")
    k, sales = sums(buyer[order_index[mask]], net[mask])
    clients = {c["c_custkey"]: c for c in customers.filter(pc.is_in(customers["c_custkey"],
               value_set=pa.array(k[np.argsort(-sales)[:20]]))).to_pylist()}
    q10 = []
    for i in np.argsort(-sales)[:20]:
        c = clients[k[i]]
        q10.append([k[i], c["c_name"], sales[i] / 10000, float(c["c_acctbal"]), country[c["c_nationkey"]],
                    c["c_address"], c["c_phone"], c["c_comment"]])
    yield "q10", q10
    germany = country[supply_country[ps_supp]] == "GERMANY"
    k, value = sums(ps_part[germany], cost[germany] * available[germany])
    threshold = int(value.sum())
    yield "q11", [[p, v / 100] for p, v in zip(k, value) if int(v) * 10000 > threshold]
    high = np.isin(priority, ("1-URGENT", "2-HIGH"))
    mask = late & (shipped < commit) & between(received, "1994-01-01", "1995-01-01")
    q12 = []
    for mode in ("MAIL", "SHIP"):
        high_lines = high[order_index[mask & is_text("l_shipmode", mode)]]
        q12.append([mode, high_lines.sum(), (~high_lines).sum()])
    yield "q12", q12
    comments = read("orders", ["o_comment"])["o_comment"]
    included = ~pc.match_substring_regex(comments, "special.*requests").to_numpy()
    totals = np.bincount(buyer[included], minlength=int(customer_key.max()) + 1)
    yield "q13", list(Counter(totals[customer_key]).items())
    promo = np.array([(s or "").startswith("PROMO") for s in types])
    mask = between(shipped, "1995-09-01", "1995-10-01")
    yield "q14", [[100.0 * net[mask & promo[item]].sum() / net[mask].sum() if mask.any() else None]]
    mask = between(shipped, "1996-01-01", "1996-04-01")
    k, rev = sums(supplier_id[mask], net[mask])
    yield "q15", [[s, supplier[s]["s_name"], supplier[s]["s_address"], supplier[s]["s_phone"],
                    rev.max() / 10000] for s in k[rev == rev.max()]]
    blocked = {k for k, s in supplier.items() if "Customer" in s["s_comment"]
               and "Complaints" in s["s_comment"].split("Customer", 1)[1]}
    ok = ((brand != "Brand#45") & np.isin(size, (49, 14, 23, 45, 19, 3, 36, 9))
          & np.array([not (s or "").startswith("MEDIUM POLISHED") for s in types]))
    sets = defaultdict(set)
    for k, s in zip(ps_part[ok[ps_part]], ps_supp[ok[ps_part]]):
        if s not in blocked:
            sets[(brand[k], types[k], size[k])].add(s)
    yield "q16", [[*k, len(s)] for k, s in sets.items()]
    chosen = (brand == "Brand#23") & (container == "MED BOX")
    idx = np.flatnonzero(chosen[item])
    units = np.bincount(item[idx], weights=quantity[idx], minlength=len(chosen)).astype(np.int64)
    count = np.bincount(item[idx], minlength=len(chosen))
    cheap = quantity[idx] * 5 * count[item[idx]] < units[item[idx]]
    yield "q17", [[scaled_sum(amount[idx[cheap]], 700)]]
    k, qty = sums(order_index, quantity)
    k, qty = k[qty > 30000], qty[qty > 30000]
    prices, names = vector(orders, "o_totalprice"), indexed(customers, "c_custkey", "c_name")
    yield "q18", [[names[buyer[k[j]]], buyer[k[j]], order[k[j]], str(order_date[k[j]]),
                    prices[k[j]] / 100, qty[j] / 100] for j in np.lexsort((order_date[k], -prices[k]))[:100]]
    air = is_text("l_shipmode", "AIR") | is_text("l_shipmode", "AIR REG")
    mask = air & is_text("l_shipinstruct", "DELIVER IN PERSON")
    eligible = np.zeros(len(item), dtype=bool)
    for number, label, low, high, maximum in ((12, "SM", 1, 11, 5), (23, "MED", 10, 20, 10),
                                              (34, "LG", 20, 30, 15)):
        forms = ("BAG" if label == "MED" else "CASE", "BOX", "PACK", "PKG")
        allowed = ((brand == f"Brand#{number}") & (size >= 1) & (size <= maximum)
                   & np.isin(container, [f"{label} {form}" for form in forms]))
        eligible |= allowed[item] & (quantity >= low * 100) & (quantity <= high * 100)
    yield "q19", [[scaled_sum(net[mask & eligible], 10000)]]
    forest = np.array([(s or "").startswith("forest") for s in indexed(parts, "p_partkey", "p_name")])
    mask = year94 & forest[item]
    quantities = dict(zip(*sums(pairs(item[mask], supplier_id[mask]), quantity[mask])))
    suppliers20 = set()
    for i in np.flatnonzero(forest[ps_part] & (country[supply_country[ps_supp]] == "CANADA")):
        key = int(ps_part[i]) * 10000 + int(ps_supp[i])
        if key in quantities and available[i] * 200 > quantities[key]:
            suppliers20.add(ps_supp[i])
    yield "q20", [[supplier[s]["s_name"], supplier[s]["s_address"]] for s in suppliers20]
    multi = np.zeros(len(order), dtype=bool)
    several_late = multi.copy()
    for m, dest_mask in ((slice(None), multi), (late, several_late)):
        lo, hi = np.full(len(order), 10000), np.zeros(len(order), dtype=int)
        np.minimum.at(lo, order_index[m], supplier_id[m])
        np.maximum.at(hi, order_index[m], supplier_id[m])
        dest_mask[:] = hi > lo
    done = (vector(orders, "o_orderstatus") == "F") & multi & ~several_late
    mask = done[order_index] & late & (country[supply_country] == "SAUDI ARABIA")[supplier_id]
    waits = Counter(supplier[s]["s_name"] for s in supplier_id[mask])
    yield "q21", sorted(waits.items(), key=lambda r: (-r[1], r[0]))[:100]
    phones = pc.utf8_slice_codeunits(customers["c_phone"], 0, 2).to_numpy()
    balances = vector(customers, "c_acctbal")
    ok = np.isin(phones, ["13", "31", "23", "29", "30", "18", "17"])
    positive = balances[ok & (balances > 0)]
    eligible = ok & (balances * len(positive) > positive.sum()) & ~np.isin(customer_key, buyer)
    yield "q22", [[code, (phones[eligible] == code).sum(), balances[eligible & (phones == code)].sum() / 100]
                   for code in np.unique(phones[eligible])]
