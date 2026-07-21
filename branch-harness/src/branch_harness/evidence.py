"""Content-addressed evidence store (§4.4).

Evaluation reports and evidence artifacts are stored by content hash; verdicts reference
them by that hash. Locally this is a directory of ``<sha256>.json`` files.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any


class EvidenceStore:
    def __init__(self, evidence_dir: str) -> None:
        self.dir = Path(evidence_dir)
        self.dir.mkdir(parents=True, exist_ok=True)

    def put(self, obj: dict[str, Any]) -> str:
        blob = json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()
        digest = hashlib.sha256(blob).hexdigest()
        path = self.dir / f"{digest}.json"
        if not path.exists():
            path.write_bytes(blob)
        return digest

    def get(self, digest: str) -> dict[str, Any]:
        return json.loads((self.dir / f"{digest}.json").read_bytes())
