"""Command line: scd2load apply | check | show."""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import duckdb

from .changes import read_changes
from .config import TableConfig
from .loader import apply_changes, check


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="scd2load", description="Apply CDC files to SCD type 2 tables in DuckDB.")
    ap.add_argument("--db", required=True, help="DuckDB database file")
    ap.add_argument("--config", required=True, help="table config YAML")
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("apply", help="apply one or more change files, in the order given")
    a.add_argument("files", nargs="+")
    a.add_argument("--strict", action="store_true", help="exit 1 if any change row is rejected")
    sub.add_parser("check", help="integrity checks: one current row per key, no overlaps")
    s = sub.add_parser("show", help="print the history of one key")
    s.add_argument("key", nargs="+")
    args = ap.parse_args(argv)
    try:
        cfg = TableConfig.from_yaml(args.config)
    except (OSError, ValueError) as e:
        print(f"scd2load: {e}", file=sys.stderr)
        return 2
    con = duckdb.connect(args.db)
    if args.cmd == "apply":
        worst = 0
        for f in args.files:
            try:
                changes, rejected = read_changes(f, cfg)
            except (OSError, ValueError) as e:
                print(f"scd2load: {e}", file=sys.stderr)
                return 2
            batch = Path(f).name + ":" + hashlib.sha256(Path(f).read_bytes()).hexdigest()[:12]
            stats = apply_changes(con, cfg, changes, batch_id=batch, rejected=len(rejected))
            print(json.dumps({"file": f, **stats.as_dict(), "notes": stats.notes}))
            for r in rejected:
                print(f"  rejected {r.source}: {r.reason}", file=sys.stderr)
            if rejected and args.strict:
                worst = 1
        problems = check(con, cfg)
        for p in problems:
            print(f"  integrity: {p}", file=sys.stderr)
        return 1 if problems else worst
    if args.cmd == "check":
        problems = check(con, cfg)
        print("OK" if not problems else "\n".join(problems))
        return 1 if problems else 0
    where = " AND ".join(f'"{k}" = ?' for k in cfg.keys)
    rows = con.execute(f'SELECT version, valid_from, valid_to, is_current, {", ".join(chr(34) + c + chr(34) for c in cfg.attributes)} '
                       f'FROM "{cfg.table}" WHERE {where} ORDER BY valid_from', args.key).fetchall()
    for r in rows:
        print(" | ".join("" if v is None else str(v) for v in r))
    return 0
