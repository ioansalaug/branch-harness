"""CLI entry: initialize fabric topology and seed the production table.

    uv run python scripts/bootstrap.py
"""

import asyncio

from branch_harness.bootstrapping import bootstrap

if __name__ == "__main__":
    asyncio.run(bootstrap())
