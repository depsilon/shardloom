# SPDX-License-Identifier: Apache-2.0
"""Independent value oracles over the frozen integer columns. No SQL evaluation."""

from __future__ import annotations

import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq


def result(names, *columns):
    return {"names": names.split(), "columns": [list(c) if isinstance(c, (list, tuple)) else
                                               np.atleast_1d(c).tolist() for c in columns]}


def grouped(keys, values=None):
    counts = np.bincount(keys)
    present = np.flatnonzero(counts)
    if values is None:
        return present, counts[present]
    # All integer partial sums in these synthetic cases are exact below 2**53.
    sums = np.bincount(keys, weights=values).astype(np.int64)
    return present, counts[present], sums[present]


def top(ids, score):
    # Input IDs are in ascending order, which breaks equal-score ties.
    return ids[np.argsort(-score[ids], kind="stable")[:100]]


def wide(path):
    scores = pq.read_table(path, columns=["score"])["score"].to_numpy()
    winners = top(np.arange(len(scores)), scores)
    lookups = np.arange(2_230_000, 2_231_000)
    scanned, looked, won, names = [], [], [], []
    for j in range(32):
        name = f"m{j:02}"
        names.append(name)
        values = pq.read_table(path, columns=[name])[name]
        scanned.append(pc.sum(values).as_py())
        looked.append(pc.take(values, lookups).to_pylist())
        won.append(pc.take(values, winners).to_pylist())
        width = j + 1
        if width in (1, 4, 16, 32):
            measures = " ".join(names)
            yield f"scan_{width}", result(" ".join(f"s{i}" for i in range(width)), *scanned)
            yield f"lookup_{width}", result("id " + measures, lookups, *looked)
            yield f"top_{width}", result("id score " + measures, winners, scores[winners], *won)


def profile(folder, name):
    path = folder / (name + ".parquet")
    if name == "wide":
        yield from wide(path)
        return
    source = pq.read_table(path, columns=["uid", "bucket", "score", "label"])
    user, bucket, score = (source[k].to_numpy() for k in ("uid", "bucket", "score"))
    ids = np.arange(len(user))
    labels = source["label"]
    label_id = pc.fill_null(pc.cast(pc.utf8_slice_codeunits(labels, start=12), "int64"), 2048).to_numpy()

    def strings(indices):
        return pc.take(labels, indices).to_pylist()

    idx = np.flatnonzero(user == 73947)[:100]
    yield "point_lookup", result("id uid score label", idx, user[idx], score[idx], strings(idx))
    for query, mask in (("key_range", (user >= 2000) & (user <= 2500)),
                        ("hot_key", user < 100), ("half_table", user < 50000)):
        yield query, result("n s", mask.sum(), score[mask].sum())
    yield "low_group", result("bucket n s", *grouped(bucket, score))
    keys, counts, sums = grouped(user, score)
    yield "high_group", result("uid n s", keys[:1000], counts[:1000], sums[:1000])
    yield "high_distinct", result("n", len(keys))
    codes, _, totals = grouped(user * 64 + bucket, score)
    yield "pair_group", result("uid bucket s", codes[:1000] // 64, codes[:1000] % 64, totals[:1000])
    codes, freq = grouped(label_id * 64 + bucket)
    labels_by_id = [f"path/{k // 32:02}/item{k:04}" for k in range(2048)] + [None]
    yield "text_int", result("label bucket n", [labels_by_id[k // 64] for k in codes[:1000]],
                             codes[:1000] % 64, freq[:1000])
    idx = top(ids[user < 10000], score)
    yield "filtered_top", result("id score label", idx, score[idx], strings(idx))
    match = user < 10000
    yield "join_10k", result("n s", match.sum(), (score[match] * (user[match] % 13 + 1)).sum())
    if name == "clustered":
        return
    million = (ids * 17) % 1_000_000
    for n in (100, 10000, 100000, 1000000):
        fk = million if n == 1000000 else user
        match = fk < n
        total = (score[match] * (fk[match] % 13 + 1)).sum()
        yield f"inner_{n}", result("n s", match.sum(), total)
        if n in (10000, 1000000):
            yield f"left_{n}", result("n matched s", len(ids), match.sum(), score.sum())
    yield "fanout5", result("n s", (user < 100).sum() * 5, score[user < 100].sum() * 10)
    codes, freq, volume = grouped((user % 17) * 23 + user % 23, score * (user % 13 + 1))
    yield "star_group", result("segment region n s", codes // 23, codes % 23, freq, volume)
    day = ids % 365
    if name == "uniform":
        yield "inner_1m", result("n s", len(ids), (score * (million % 13 + 1)).sum())
        yield "wide_join_count", result("segment n s", *grouped(million % 17, score))
        yield "volume_by_day", result("day n", *grouped(day))
        codes = np.unique((day * 100000 + user)[day < 15])
        yield "active_users", result("day n", *grouped(codes // 100000))
        codes, freq = grouped(label_id[(label_id >= 96) & (label_id < 128)])
        order = np.lexsort((codes, -freq))[:50]
        yield "path_prefix", result("label n", [labels_by_id[k] for k in codes[order]], freq[order])
        mask = user < 1000
        lo, hi = np.full(1000, 365), np.full(1000, -1)
        np.minimum.at(lo, user[mask], day[mask])
        np.maximum.at(hi, user[mask], day[mask])
        k, n = grouped(user[mask])
        yield "session_summary", result("uid first_day last_day n", k, lo[k], hi[k], n)
        common = np.intersect1d(user[day < 30], user[(day >= 30) & (day < 60)])
        yield "retention_proxy", result("n", len(common))
        yield "conversion_proxy", result("bucket n converted", *grouped(bucket, score > 5000))
        yield "alerts", result("n", (grouped(bucket, score)[2] > 0).sum())
        newest = np.full(100000, -1)
        np.maximum.at(newest, user[:50000], ids[:50000])
        k = np.flatnonzero(newest >= 0)[:1000]
        yield "latest_per_user", result("uid id", k, newest[k])
        yield "text_search", result("n", ((label_id >= 120) & (label_id < 130)).sum())
        idx = np.flatnonzero((day == 90) & (bucket == 5))[:500]
        metric = [None if j % 11 == 0 else int(score[j]) for j in idx]
        yield "drilldown", result("id uid bucket metric label", idx, user[idx], bucket[idx], metric, strings(idx))
        k, _, first = grouped(bucket, np.where(day < 180, score, 0))
        yield "compare_periods", result("bucket first_half last_half", k, first, grouped(bucket, score)[2] - first)
        k, _, s = grouped(day // 30, score)
        yield "monthly_like", result("period s", k, s)
        k, _, s = grouped(np.rint(day / 30).astype(np.int64), score)
        yield "rounded_month", result("period s", k, s)
    else:
        idx = np.flatnonzero(user == 1)[:300]
        yield "lookup_hot", result("id uid bucket score label", idx, user[idx], bucket[idx], score[idx], strings(idx))
        mask = user < 100
        yield "customer_metric", result("uid n s", *grouped(user[mask], np.where(ids[mask] % 11, score[mask], 0)))
        exceptions = (ids % 11 == 0) | (score > 9900)
        yield "exception_report", result("bucket n", *grouped(bucket[exceptions]))
        lo, hi = np.full(64, 10001), np.full(64, -10001)
        np.minimum.at(lo, bucket, score)
        np.maximum.at(hi, bucket, score)
        k, n, amount = grouped(bucket, score)
        yield "price_buckets", result("bucket lo hi a", k, lo[k], hi[k], amount / n)
        mask = (user < 10000) & (user % 23 == 5)
        yield "attribute_filter", result("segment n s", *grouped(user[mask] % 17, score[mask]))
        order = np.lexsort((keys, -sums))[:100]
        yield "largest_accounts", result("uid s", keys[order], sums[order])
        yield "inactive_dim", result("key_id", np.setdiff1d(np.arange(100), user[day == 1]))
        yield "exception_union", result("n", exceptions.sum())
