"""Read and validate CDC change records."""
from __future__ import annotations

import csv
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from .config import TableConfig

OPS = {"I": "I", "INSERT": "I", "C": "I", "CREATE": "I", "U": "U", "UPDATE": "U",
       "D": "D", "DELETE": "D", "R": "I", "READ": "I"}   # R = snapshot read (Debezium style)


@dataclass(frozen=True)
class Change:
    key: tuple
    op: str                      # I, U or D
    ts: datetime                 # when the change happened at the source
    seq: int                     # source order, breaks ties at the same ts
    values: Optional[tuple]      # after-image of tracked + type1 columns; None for deletes
    source: str                  # file:line, for error messages


@dataclass
class Rejected:
    source: str
    reason: str


def parse_ts(value: str) -> datetime:
    v = str(value).strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(v)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).replace(tzinfo=None)   # stored as naive UTC


def _records(path: Path):
    text = path.read_text(encoding="utf-8")
    if path.suffix.lower() in (".jsonl", ".ndjson"):
        for i, line in enumerate(text.splitlines(), 1):
            if line.strip():
                yield i, json.loads(line)
    elif path.suffix.lower() == ".csv":
        for i, row in enumerate(csv.DictReader(text.splitlines()), 2):
            yield i, row
    else:
        raise ValueError(f"{path}: use .csv or .jsonl")


def read_changes(path: str | Path, cfg: TableConfig) -> tuple[list[Change], list[Rejected]]:
    path = Path(path)
    changes, rejected = [], []
    for line, rec in _records(path):
        src = f"{path.name}:{line}"
        try:
            op = OPS.get(str(rec.get(cfg.op_column, "")).strip().upper())
            if op is None:
                raise ValueError(f"unknown op {rec.get(cfg.op_column)!r}")
            missing_keys = [k for k in cfg.keys if rec.get(k) in (None, "")]
            if missing_keys:
                raise ValueError(f"missing key {missing_keys}")
            ts = parse_ts(rec[cfg.ts_column])
            seq = int(rec.get(cfg.seq_column) or 0)
            values = None
            if op != "D":
                missing = [c for c in cfg.attributes if c not in rec]
                if missing:
                    raise ValueError(f"after-image is missing columns {missing}")
                values = tuple(None if rec[c] in ("", None) else str(rec[c]) for c in cfg.attributes)
            key = tuple(str(rec[k]) for k in cfg.keys)
            changes.append(Change(key, op, ts, seq, values, src))
        except (ValueError, KeyError, TypeError) as e:
            rejected.append(Rejected(src, str(e) if not isinstance(e, KeyError) else f"missing column {e.args[0]!r}"))
    return changes, rejected
