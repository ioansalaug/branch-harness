"""Command-line entry point.

    branch-harness bootstrap        # create fabric topology + seed main.customers
    branch-harness demo [--llm]     # full end-to-end demonstration
    branch-harness clean            # delete leftover agent/* branches
"""

from __future__ import annotations

import argparse
import asyncio

from .bootstrapping import bootstrap
from .catalog import Catalog
from .demo import run_demo
from .watch import run_watch


def _clean() -> None:
    cat = Catalog()
    for ref in cat.list_branches():
        name = ref.get("name", "")
        if name.startswith("agent/"):
            try:
                cat.delete_branch(name)
                print(f"deleted {name}")
            except Exception as e:
                print(f"skip {name}: {e}")
    cat.close()


def main() -> None:
    parser = argparse.ArgumentParser(prog="branch-harness")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("bootstrap", help="create fabric topology and seed the production table")
    demo_p = sub.add_parser("demo", help="run the end-to-end demonstration")
    demo_p.add_argument("--llm", action="store_true",
                        help="run scenario A with the Claude Agent SDK worker (needs OAuth token)")
    watch_p = sub.add_parser("watch", help="run ONE task and render it live as it executes")
    watch_p.add_argument("scenario", nargs="?", default="clean",
                         choices=["clean", "buggy", "gaming"],
                         help="which task to run (default: clean)")
    watch_p.add_argument("--llm", action="store_true",
                         help="drive the worker with the Claude Agent SDK (needs OAuth token)")
    watch_p.add_argument("--keep-branch", action="store_true",
                         help="do not delete the agent branch afterward")
    sub.add_parser("clean", help="delete leftover agent/* branches")

    args = parser.parse_args()
    if args.command == "bootstrap":
        asyncio.run(bootstrap())
    elif args.command == "demo":
        asyncio.run(run_demo(use_llm=args.llm))
    elif args.command == "watch":
        asyncio.run(run_watch(args.scenario, use_llm=args.llm, keep_branch=args.keep_branch))
    elif args.command == "clean":
        _clean()


if __name__ == "__main__":
    main()
