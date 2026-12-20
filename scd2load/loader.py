"""Apply changes to a type 2 dimension table.

For every key touched by a batch, the loader reads that key's existing history,
turns it back into a timeline of states, merges the new changes in at their
source timestamps, and writes the rebuilt history back in one transaction.
Because history is rebuilt from a timeline, late-arriving changes land in the
right place, replays of the same change are no-ops, and re-running a batch
gives the same table.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

import duckdb

from .changes import Change
from .config import TableConfig

OPEN_END = None   # valid_to of the current version


@dataclass
class Stats:
    changes: int = 0
    keys_touched: int = 0
    new_versions: int = 0
    closed_by_delete: int = 0
    late_arriving: int = 0
    duplicates: int = 0
    no_change: int = 0
    reinserted_after_delete: int = 0
    rejected: int = 0
    notes: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {k: v for k, v in self.__dict__.items() if k != "notes"}


def _q(name: str) -> str:
    return '"' + name + '"'


def row_hash(values: tuple) -> str:
    return hashlib.sha256("\x1f".join("\x00" if v is None else v for v in values).encode()).hexdigest()[:16]


def ensure_table(con: duckdb.DuckDBPyConnection, cfg: TableConfig) -> None:
    cols = [f"{_q(c)} VARCHAR NOT NULL" for c in cfg.keys] + [f"{_q(c)} VARCHAR" for c in cfg.attributes]
    cols += ["valid_from TIMESTAMP NOT NULL", "valid_to TIMESTAMP", "is_current BOOLEAN NOT NULL",
             "version INTEGER NOT NULL", "row_hash VARCHAR NOT NULL", "loaded_batch VARCHAR"]
    con.execute(f"CREATE TABLE IF NOT EXISTS {_q(cfg.table)} ({', '.join(cols)})")
    con.execute("CREATE TABLE IF NOT EXISTS scd2_batches (table_name VARCHAR, batch_id VARCHAR, "
                "loaded_at TIMESTAMP DEFAULT now(), stats VARCHAR, PRIMARY KEY (table_name, batch_id))")


def _history(con, cfg: TableConfig, key: tuple) -> list[tuple]:
    where = " AND ".join(f"{_q(k)} = ?" for k in cfg.keys)
    attrs = ", ".join(_q(c) for c in cfg.attributes)
    return con.execute(f"SELECT valid_from, valid_to, {attrs} FROM {_q(cfg.table)} WHERE {where} "
                       f"ORDER BY valid_from", list(key)).fetchall()


def _timeline_from_history(rows: list[tuple]) -> list[tuple[datetime, Optional[tuple]]]:
    """Versions -> [(ts, state)], with state None meaning 'deleted from ts'."""
    events = []
    for i, (vf, vt, *vals) in enumerate(rows):
        events.append((vf, tuple(vals)))
        nxt = rows[i + 1][0] if i + 1 < len(rows) else None
        if vt is not None and vt != nxt:
            events.append((vt, None))
    return events


def _merge(cfg: TableConfig, history: list[tuple], changes: list[Change], stats: Stats):
    events = _timeline_from_history(history)
    n = len(cfg.tracked)
    tracked = lambda st: None if st is None else st[:n]   # type 1 columns are rewritten, so compare tracked only
    known = {(ts, tracked(st)) for ts, st in events}
    last_existing = max((ts for ts, _ in events), default=None)
    # sort new changes by source time, then sequence; same (ts, seq) seen twice is a duplicate
    seen = set()
    for ch in sorted(changes, key=lambda c: (c.ts, c.seq)):
        state = None if ch.op == "D" else ch.values
        ident = (ch.ts, ch.seq, ch.op, state)
        if ident in seen or (ch.ts, tracked(state)) in known:
            stats.duplicates += 1
            continue
        seen.add(ident)
        if last_existing is not None and ch.ts < last_existing:
            stats.late_arriving += 1
        events.append((ch.ts, state))
    # at the same timestamp, the last event in (ts, seq) order wins; existing history sorts first
    by_ts: dict[datetime, Optional[tuple]] = {}
    for ts, st in events:
        by_ts[ts] = st
    timeline = sorted(by_ts.items(), key=lambda x: x[0])
    live = [st for _, st in timeline if st is not None]
    latest_type1 = live[-1][n:] if live else ()
    # collapse: drop states equal to the previous state (no-op updates, repeated deletes)
    collapsed: list[tuple[datetime, Optional[tuple]]] = []
    for ts, st in timeline:
        prev = collapsed[-1][1] if collapsed else None
        if collapsed and tracked(st) == tracked(prev) and (st is None) == (prev is None):
            stats.no_change += 1
            continue
        if not collapsed and st is None:      # delete before anything existed
            stats.no_change += 1
            continue
        collapsed.append((ts, st))
    return collapsed, latest_type1


def _versions(cfg: TableConfig, timeline, latest_type1=()):
    """Timeline -> version rows (valid_from, valid_to, state). Type 1 columns take the latest value."""
    out = []
    for i, (ts, st) in enumerate(timeline):
        if st is None:
            continue
        nxt = timeline[i + 1][0] if i + 1 < len(timeline) else OPEN_END
        out.append([ts, nxt, list(st)])
    if cfg.type1 and out:
        for v in out:
            v[2][len(cfg.tracked):] = list(latest_type1)
    return out


def apply_changes(con: duckdb.DuckDBPyConnection, cfg: TableConfig, changes: list[Change],
                  batch_id: Optional[str] = None, rejected: int = 0) -> Stats:
    ensure_table(con, cfg)
    stats = Stats(changes=len(changes), rejected=rejected)
    if batch_id is not None:
        done = con.execute("SELECT stats FROM scd2_batches WHERE table_name = ? AND batch_id = ?",
                           [cfg.table, batch_id]).fetchone()
        if done:
            stats.notes.append(f"batch {batch_id} was already loaded; nothing to do")
            stats.duplicates = len(changes)
            return stats
    by_key: dict[tuple, list[Change]] = {}
    for ch in changes:
        by_key.setdefault(ch.key, []).append(ch)
    stats.keys_touched = len(by_key)
    where = " AND ".join(f"{_q(k)} = ?" for k in cfg.keys)
    cols = [*cfg.keys, *cfg.attributes, "valid_from", "valid_to", "is_current", "version", "row_hash", "loaded_batch"]
    insert = f"INSERT INTO {_q(cfg.table)} ({', '.join(_q(c) for c in cols)}) VALUES ({', '.join('?' * len(cols))})"
    con.execute("BEGIN TRANSACTION")
    try:
        for key, chs in by_key.items():
            history = _history(con, cfg, key)
            old_versions = {(r[0], r[1], tuple(r[2:])) for r in history}
            was_deleted = bool(history) and history[-1][1] is not None
            timeline, latest_type1 = _merge(cfg, history, chs, stats)
            versions = _versions(cfg, timeline, latest_type1)
            new_set = {(vf, vt, tuple(vals)) for vf, vt, vals in versions}
            if new_set == old_versions:
                continue
            stats.new_versions += len({(vf, tuple(v[:len(cfg.tracked)])) for vf, _, v in versions} -
                                      {(r[0], tuple(r[2:2 + len(cfg.tracked)])) for r in history})
            old_deletes = sum(1 for _, st in _timeline_from_history(history) if st is None)
            stats.closed_by_delete += max(0, sum(1 for _, st in timeline if st is None) - old_deletes)
            if was_deleted and versions and versions[-1][1] is None:
                stats.reinserted_after_delete += 1
            con.execute(f"DELETE FROM {_q(cfg.table)} WHERE {where}", list(key))
            for n, (vf, vt, vals) in enumerate(versions, 1):
                con.execute(insert, [*key, *vals, vf, vt, vt is None, n,
                                     row_hash(tuple(vals[:len(cfg.tracked)])), batch_id])
        if batch_id is not None:
            import json
            con.execute("INSERT INTO scd2_batches (table_name, batch_id, stats) VALUES (?, ?, ?)",
                        [cfg.table, batch_id, json.dumps(stats.as_dict())])
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return stats


def check(con: duckdb.DuckDBPyConnection, cfg: TableConfig) -> list[str]:
    """Integrity checks on the whole table. Returns a list of problems (empty if clean)."""
    t, keys = _q(cfg.table), ", ".join(_q(k) for k in cfg.keys)
    problems = []
    multi = con.execute(f"SELECT {keys}, count(*) FROM {t} WHERE is_current GROUP BY {keys} HAVING count(*) > 1").fetchall()
    problems += [f"more than one current row for {r[:-1]}" for r in multi]
    overlap = con.execute(
        f"SELECT a.{_q(cfg.keys[0])}, a.valid_from, b.valid_from FROM {t} a JOIN {t} b USING ({keys}) "
        f"WHERE a.valid_from < b.valid_from AND (a.valid_to IS NULL OR a.valid_to > b.valid_from)").fetchall()
    problems += [f"overlapping versions for {r[0]} at {r[1]} and {r[2]}" for r in overlap]
    bad = con.execute(f"SELECT {keys}, valid_from FROM {t} WHERE valid_to IS NOT NULL AND valid_to <= valid_from").fetchall()
    problems += [f"empty or negative interval for {r[:-1]} at {r[-1]}" for r in bad]
    flag = con.execute(f"SELECT count(*) FROM {t} WHERE is_current <> (valid_to IS NULL)").fetchone()[0]
    if flag:
        problems.append(f"{flag} rows where is_current does not match valid_to")
    return problems
