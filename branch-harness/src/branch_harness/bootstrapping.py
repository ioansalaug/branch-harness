"""Bootstrap: create the fabric topology and seed the production `main` table.

Idempotent-ish: creates the JetStream streams/KV, the namespace, and the seed table on
`main` if absent. Safe to re-run; it will not duplicate seed rows if the table exists.
"""

from __future__ import annotations

import datetime as dt

import pyarrow as pa

from .catalog import Catalog
from .contract import load_contract
from .fabric import Fabric

_SEED_ROWS = [
    (1, "Ada Lovelace", "ada@example.com", "GB"),
    (2, "Alan Turing", "alan@example.com", "GB"),
    (3, "Grace Hopper", "grace@example.com", "US"),
    (4, "Katherine Johnson", "katherine@example.com", "US"),
    (5, "Edsger Dijkstra", "edsger@example.com", "NL"),
    (6, "Barbara Liskov", "barbara@example.com", "US"),
    (7, "Tim Berners-Lee", "tim@example.com", "GB"),
    (8, "Margaret Hamilton", "margaret@example.com", "US"),
]


async def bootstrap() -> None:
    contract = load_contract("customers")
    cat = Catalog()

    # 1. Fabric topology (streams + KV).
    fabric = await Fabric().connect()
    await fabric.ensure_topology()
    print("fabric: streams TASKS/BRANCH_EVENTS/GATE/AUDIT + KV leases/gatestate ready")

    # 2. Seed the production table on main.
    rc = cat.rest_catalog("main")
    try:
        rc.create_namespace(contract.namespace)
        print(f"catalog: namespace '{contract.namespace}' created")
    except Exception:
        print(f"catalog: namespace '{contract.namespace}' exists")

    schema = contract.arrow_schema()
    try:
        rc.load_table(contract.identifier)
        print(f"catalog: table '{contract.identifier}' already exists on main — skipping seed")
    except Exception:
        tbl = rc.create_table(contract.identifier, schema=schema)
        base = dt.datetime(2026, 1, 1)
        rows = pa.table(
            {
                "id": [r[0] for r in _SEED_ROWS],
                "name": [r[1] for r in _SEED_ROWS],
                "email": [r[2] for r in _SEED_ROWS],
                "country": [r[3] for r in _SEED_ROWS],
                "signup_ts": [base + dt.timedelta(days=i) for i in range(len(_SEED_ROWS))],
            },
            schema=schema,
        )
        tbl.append(rows)
        print(f"catalog: seeded '{contract.identifier}' on main with {len(_SEED_ROWS)} rows")

    head = cat.ref_head("main")
    print(f"main head: {head[:16]}  rows: {cat.row_count('main', contract.identifier)}")
    await fabric.close()
    cat.close()
