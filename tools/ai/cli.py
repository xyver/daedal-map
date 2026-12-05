"""Manage an installed local AI provider key without exposing it in commands."""

from __future__ import annotations

import argparse
import getpass
import json
import os
from pathlib import Path

from .secrets import delete_key, set_key, status


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("set-key", "status", "delete-key"))
    parser.add_argument("--provider", default="anthropic", choices=("anthropic",))
    parser.add_argument("--state-dir", type=Path, default=Path(os.environ.get("STATE_DIR", "")))
    args = parser.parse_args()
    if str(args.state_dir) in {"", "."}:
        parser.error("Set STATE_DIR or pass --state-dir for the Mapping runtime state folder")
    if args.action == "set-key":
        set_key(args.state_dir, args.provider, getpass.getpass(f"{args.provider} API key: "))
        print(f"{args.provider} key saved for this Windows user")
    elif args.action == "delete-key":
        delete_key(args.state_dir, args.provider)
        print(f"{args.provider} key removed")
    else:
        print(json.dumps(status(args.state_dir)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
