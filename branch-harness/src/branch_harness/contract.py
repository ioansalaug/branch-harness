"""Data-contract loading and Arrow-schema mapping.

The data contract (contracts/*.json) is the estate metadata the harness evaluates against:
the declared schema, sensitivity labels, and deterministic DQ rules. Tier 0 checks schema
conformance; tier 1 runs the DQ rules; the risk score reads the sensitivity labels.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa

from .config import get_settings

_ICEBERG_TO_ARROW = {
    "long": pa.int64(),
    "int": pa.int32(),
    "string": pa.string(),
    "double": pa.float64(),
    "boolean": pa.bool_(),
    "timestamp": pa.timestamp("us"),
    "date": pa.date32(),
}


@dataclass
class Contract:
    table: str
    namespace: str
    schema: list[dict[str, Any]]
    sensitivity: dict[str, str]
    dq_rules: list[dict[str, Any]]

    @property
    def identifier(self) -> str:
        return f"{self.namespace}.{self.table}"

    def arrow_schema(self) -> pa.Schema:
        fields = []
        for col in self.schema:
            atype = _ICEBERG_TO_ARROW[col["type"]]
            fields.append(pa.field(col["name"], atype, nullable=not col.get("required", False)))
        return pa.schema(fields)

    def columns(self) -> list[str]:
        return [c["name"] for c in self.schema]

    def pii_columns(self) -> list[str]:
        return [c for c, label in self.sensitivity.items() if label == "PII"]


def load_contract(name: str = "customers") -> Contract:
    path = Path(get_settings().project_root) / "contracts" / f"{name}.json"
    data = json.loads(path.read_text())
    return Contract(
        table=data["table"],
        namespace=data["namespace"],
        schema=data["schema"],
        sensitivity=data.get("sensitivity", {}),
        dq_rules=data.get("dq_rules", []),
    )
