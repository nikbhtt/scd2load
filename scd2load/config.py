"""Table configuration, read from YAML."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RESERVED = {"valid_from", "valid_to", "is_current", "version", "row_hash", "loaded_batch"}


@dataclass
class TableConfig:
    table: str
    keys: list[str]
    tracked: list[str]                       # type 2: a change opens a new version
    type1: list[str] = field(default_factory=list)   # type 1: latest value overwrites all versions
    ts_column: str = "change_ts"
    op_column: str = "op"
    seq_column: str = "seq"

    def __post_init__(self):
        cols = [self.table, *self.keys, *self.tracked, *self.type1, self.ts_column, self.op_column, self.seq_column]
        bad = [c for c in cols if not _IDENT.match(c)]
        if bad:
            raise ValueError(f"not a plain identifier: {bad}")
        if not self.keys or not self.tracked:
            raise ValueError("config needs at least one key and one tracked column")
        clash = RESERVED & set(self.keys + self.tracked + self.type1)
        if clash:
            raise ValueError(f"column names reserved for history columns: {sorted(clash)}")
        overlap = set(self.tracked) & set(self.type1) | set(self.keys) & set(self.tracked + self.type1)
        if overlap:
            raise ValueError(f"a column can only be a key, tracked or type1: {sorted(overlap)}")

    @property
    def attributes(self) -> list[str]:
        return self.tracked + self.type1

    @classmethod
    def from_yaml(cls, path: str | Path) -> "TableConfig":
        d = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
        try:
            return cls(table=d["table"], keys=list(d["keys"]), tracked=list(d["tracked"]),
                       type1=list(d.get("type1", [])), ts_column=d.get("ts_column", "change_ts"),
                       op_column=d.get("op_column", "op"), seq_column=d.get("seq_column", "seq"))
        except KeyError as e:
            raise ValueError(f"config is missing {e.args[0]!r}") from None
