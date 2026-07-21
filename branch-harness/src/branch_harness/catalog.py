"""Catalog access: Nessie branch/merge (control) + PyIceberg table IO (data).

The catalog is the sole source of truth for data state (P1) and the single policy
enforcement point for the data plane (§3.4). Branch reference operations go through the
Nessie API v2; table reads/writes go through PyIceberg's Iceberg-REST client. Merge is a
compare-and-swap on the target head (TB3), with the evaluated source hash pinned to close
the commit-after-evaluation TOCTOU window (TB4).
"""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import quote

import httpx
import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog

from .config import Settings, get_settings


class MergeConflict(RuntimeError):
    """Raised when a CAS merge is rejected (target head moved, or table conflict)."""


@dataclass
class MergeResult:
    applied: bool
    resultant_hash: str | None
    raw: dict


class Catalog:
    def __init__(self, settings: Settings | None = None) -> None:
        self.s = settings or get_settings()
        self._http = httpx.Client(timeout=30.0)

    # --- reference (branch) operations, Nessie API v2 ---------------------------------

    def ref_head(self, ref: str) -> str:
        r = self._http.get(f"{self.s.nessie_api_uri}/trees/{quote(ref, safe='')}")
        r.raise_for_status()
        return r.json()["reference"]["hash"]

    def create_branch(self, branch: str, from_ref: str = "main", from_hash: str | None = None) -> str:
        """Create `branch` from `from_hash` (or the current head of `from_ref`); return the
        fork commit. Reads are pinned to this commit (mitigates poisoned reads)."""
        fork = from_hash or self.ref_head(from_ref)
        r = self._http.post(
            f"{self.s.nessie_api_uri}/trees",
            params={"name": branch, "type": "BRANCH"},
            json={"type": "BRANCH", "name": from_ref, "hash": fork},
        )
        r.raise_for_status()
        return fork

    def merge_to_main(self, branch: str, source_hash: str, expected_main_hash: str) -> MergeResult:
        """CAS merge `branch@source_hash` into `main`, expecting main to still be at
        `expected_main_hash`. Only the promoter should call this (P5)."""
        target = quote(f"main@{expected_main_hash}", safe="")
        r = self._http.post(
            f"{self.s.nessie_api_uri}/trees/{target}/history/merge",
            json={"fromRefName": branch, "fromHash": source_hash},
        )
        if r.status_code >= 400:
            raise MergeConflict(f"merge rejected ({r.status_code}): {r.text[:300]}")
        body = r.json()
        return MergeResult(
            applied=bool(body.get("wasApplied")),
            resultant_hash=body.get("resultantTargetHash"),
            raw=body,
        )

    def delete_branch(self, branch: str) -> None:
        head = self.ref_head(branch)
        r = self._http.delete(f"{self.s.nessie_api_uri}/trees/{quote(branch, safe='')}@{head}")
        r.raise_for_status()

    def list_branches(self) -> list[dict]:
        r = self._http.get(f"{self.s.nessie_api_uri}/trees")
        r.raise_for_status()
        return r.json().get("references", [])

    def diff_tables_touched(self, from_ref: str, to_ref: str) -> list[str]:
        """Tables whose content changed between two refs (Nessie diff). Used for the
        risk score's `tables_touched` and to reconcile agent claims (surveyor)."""
        r = self._http.get(
            f"{self.s.nessie_api_uri}/trees/{quote(from_ref, safe='')}/diff/{quote(to_ref, safe='')}"
        )
        r.raise_for_status()
        touched: list[str] = []
        for entry in r.json().get("diffs", []):
            key = entry.get("key", {})
            elements = key.get("elements", [])
            if elements:
                touched.append(".".join(elements))
        return touched

    def commit_log(self, ref: str, limit: int = 20) -> list[dict]:
        r = self._http.get(
            f"{self.s.nessie_api_uri}/trees/{quote(ref, safe='')}/history",
            params={"maxRecords": limit},
        )
        r.raise_for_status()
        return r.json().get("logEntries", [])

    # --- table IO, PyIceberg -----------------------------------------------------------

    def rest_catalog(self, ref: str) -> RestCatalog:
        props = self.s.iceberg_catalog_props(ref)
        props["uri"] = f"{self.s.nessie_iceberg_uri.rstrip('/')}/{quote(ref, safe='')}"
        return RestCatalog(ref.replace("/", "_"), **props)

    def load_table(self, ref: str, table: str):
        return self.rest_catalog(ref).load_table(table)

    def scan_arrow(self, ref: str, table: str) -> pa.Table:
        return self.load_table(ref, table).scan().to_arrow()

    def row_count(self, ref: str, table: str) -> int:
        return self.scan_arrow(ref, table).num_rows

    def appended_rows(self, branch: str, table: str, fork_ref: str, key: str = "id") -> list[dict]:
        """The exact rows the worker appended: the multiset difference (branch − fork) over
        all columns (append-only ⇒ this is precisely what was written). Uses ``EXCEPT ALL``
        so a row that duplicates an existing key still shows (it differs in other columns).
        Each row is tagged ``_new_key`` (its ``key`` did not exist on the fork) so the
        renderer can distinguish net-new rows from duplicate-key writes."""
        import duckdb

        branch_arrow = self.scan_arrow(branch, table)
        fork_arrow = self.scan_arrow(fork_ref, table)
        con = duckdb.connect()
        con.register("b", branch_arrow)
        con.register("f", fork_arrow)
        rows = con.execute(
            f'SELECT * FROM (SELECT * FROM b EXCEPT ALL SELECT * FROM f) ORDER BY "{key}"'
        ).fetch_arrow_table().to_pylist()
        fork_keys = set(con.execute(f'SELECT "{key}" FROM f').fetch_arrow_table().to_pydict()[key])
        con.close()
        for r in rows:  # tag new-vs-duplicate key; make timestamps print-friendly
            r["_new_key"] = r.get(key) not in fork_keys
            for k, v in list(r.items()):
                if hasattr(v, "isoformat"):
                    r[k] = v.isoformat()
        return rows

    def schema_fields(self, ref: str, table: str) -> list[tuple[str, str, bool]]:
        """(name, iceberg-type-str, required) for each column."""
        tbl = self.load_table(ref, table)
        return [(f.name, str(f.field_type), f.required) for f in tbl.schema().fields]

    def close(self) -> None:
        self._http.close()
