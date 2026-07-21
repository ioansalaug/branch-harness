"""Runtime configuration loaded from the environment / .env.

Central place for the endpoints and identities the harness needs. Also enforces the
worker-auth invariant: the Claude Agent SDK worker authenticates via the OAuth token
``CLAUDE_CODE_OAUTH_TOKEN`` and must NOT see ``ANTHROPIC_API_KEY`` (which would take
precedence over the OAuth token).
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

_PROJECT_ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    # BH_ prefix namespaces our config so ambient env vars (a stray NATS_URL, a global
    # S3_ENDPOINT, etc.) can't shadow the values we ship in .env.
    model_config = SettingsConfigDict(
        env_file=str(_PROJECT_ROOT / ".env"),
        env_file_encoding="utf-8",
        env_prefix="BH_",
        extra="ignore",
    )

    # Fabric (NATS JetStream)
    nats_url: str = "nats://localhost:4222"

    # Catalog (Nessie)
    nessie_iceberg_uri: str = "http://localhost:19120/iceberg"
    nessie_api_uri: str = "http://localhost:19120/api/v2"

    # S3 (MinIO) storage backing the Iceberg warehouse
    s3_endpoint: str = "http://localhost:9000"
    s3_access_key: str = "minioadmin"
    s3_secret_key: str = "minioadmin"
    s3_region: str = "us-east-1"

    # Worker (Claude Agent SDK)
    worker_model: str = "claude-opus-4-8"
    claude_code_oauth_token: str = ""

    # Local content-addressed evidence store
    evidence_dir: str = str(_PROJECT_ROOT / "evidence")

    # Signing key material (ed25519) for verdicts
    keys_dir: str = str(_PROJECT_ROOT / "keys")

    @property
    def project_root(self) -> Path:
        return _PROJECT_ROOT

    def iceberg_uri_for(self, ref: str) -> str:
        """Nessie serves an Iceberg REST catalog per reference at /iceberg/{ref}."""
        return f"{self.nessie_iceberg_uri.rstrip('/')}/{ref}"

    def iceberg_catalog_props(self, ref: str) -> dict[str, str]:
        """PyIceberg RestCatalog properties for a given branch/reference.

        Includes the S3/MinIO client-side IO settings so PyIceberg can read and write
        data files directly (Nessie brokers metadata pointers; the client does the IO).
        """
        return {
            "uri": self.iceberg_uri_for(ref),
            # Nessie vends `py-io-impl: FsspecFileIO` in the table config (server overrides
            # win), so the client uses fsspec S3 IO (backed by s3fs).
            "s3.endpoint": self.s3_endpoint,
            "s3.access-key-id": self.s3_access_key,
            "s3.secret-access-key": self.s3_secret_key,
            "s3.region": self.s3_region,
            "s3.path-style-access": "true",
        }

    def worker_env(self) -> dict[str, str]:
        """Environment for the Agent SDK subprocess: OAuth token in, API key stripped."""
        env = dict(os.environ)
        env.pop("ANTHROPIC_API_KEY", None)
        if self.claude_code_oauth_token:
            env["CLAUDE_CODE_OAUTH_TOKEN"] = self.claude_code_oauth_token
        return env


@lru_cache
def get_settings() -> Settings:
    return Settings()
