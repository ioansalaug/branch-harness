"""Shared scenario row-builders for the demo and the `watch` command.

Kept separate so both entry points construct identical task inputs.
"""

from __future__ import annotations

import datetime as dt

from .catalog import Catalog

TABLE = "sales.customers"


def next_ids(cat: Catalog, n: int, table: str = TABLE) -> list[int]:
    arrow = cat.scan_arrow("main", table)
    existing = [v.as_py() for v in arrow["id"]] if arrow.num_rows else [0]
    start = max(existing) + 1
    return list(range(start, start + n))


def rows(ids: list[int], country: str = "US") -> list[dict]:
    base = dt.datetime(2026, 4, 1)
    return [
        {"id": i, "name": f"Customer {i}", "email": f"c{i}@example.com",
         "country": country, "signup_ts": (base + dt.timedelta(days=k)).date().isoformat()}
        for k, i in enumerate(ids)
    ]


def clean_rows(cat: Catalog) -> list[dict]:
    """Two contract-valid new customers."""
    return rows(next_ids(cat, 2))


def buggy_rows(cat: Catalog) -> list[dict]:
    """A duplicate id (id=1 already on main) and a disallowed country — trips tier 1."""
    dup = rows([1])[0]
    bad_country = rows(next_ids(cat, 1), country="ZZ")[0]
    return [dup, bad_country]
