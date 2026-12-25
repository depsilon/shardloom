# SPDX-License-Identifier: Apache-2.0
"""Use one native plan to count repeat buyers and check the committed Vortex file."""

from pathlib import Path
from tempfile import TemporaryDirectory
import shardloom as sl

with TemporaryDirectory() as tmp, sl.context(transport="native") as ctx:
    orders = ctx.from_rows([
        {"customer": "Ada", "order_id": 1, "paid": True},
        {"customer": "Ada", "order_id": 2, "paid": True},
        {"customer": "Lin", "order_id": 3, "paid": True},
        {"customer": "Lin", "order_id": 4, "paid": False},
    ])
    paid = orders.filter(sl.col("paid"))
    repeat_buyers = ctx.sql(
        "SELECT customer, COUNT(*) AS purchases FROM paid "
        "GROUP BY customer HAVING COUNT(*) >= :minimum",
        relations={"paid": paid},
        parameters={"minimum": 2},
    )
    path = Path(tmp) / "repeat-buyers.vortex"
    receipt = repeat_buyers.write_vortex(path)
    if receipt.output_commit_status != "committed":
        raise RuntimeError("The Vortex file was not committed")
    reopened = ctx.read_vortex(path).collect()
    print(reopened.to_rows())
