from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from scd2load.changes import Change, parse_ts, read_changes
from scd2load.cli import main
from scd2load.config import TableConfig
from scd2load.loader import apply_changes, check

EX = Path(__file__).resolve().parents[1] / "examples"
CFG = TableConfig(table="dim_c", keys=["id"], tracked=["city", "plan"], type1=["name"])


def ch(key, op, ts, seq, city=None, plan=None, name="N"):
    vals = None if op == "D" else (city, plan, name)
    return Change((key,), op, parse_ts(ts), seq, vals, "test")


def history(con, key="K1"):
    return con.execute("SELECT city, plan, name, valid_from, valid_to, is_current, version FROM dim_c "
                       "WHERE id = ? ORDER BY valid_from", [key]).fetchall()


@pytest.fixture
def con():
    c = duckdb.connect(":memory:")
    yield c
    c.close()


def test_update_opens_new_version_and_closes_old(con):
    apply_changes(con, CFG, [ch("K1", "I", "2026-01-01T00:00:00Z", 1, "Pune", "basic"),
                             ch("K1", "U", "2026-02-01T00:00:00Z", 2, "Delhi", "basic")])
    h = history(con)
    assert [(r[0], r[5], r[6]) for r in h] == [("Pune", False, 1), ("Delhi", True, 2)]
    assert h[0][4] == h[1][3] == datetime(2026, 2, 1)          # closed exactly when the next one opens
    assert check(con, CFG) == []


def test_no_op_update_and_exact_duplicate_add_nothing(con):
    a = ch("K1", "I", "2026-01-01T00:00:00Z", 1, "Pune", "basic")
    s = apply_changes(con, CFG, [a, a, ch("K1", "U", "2026-01-05T00:00:00Z", 2, "Pune", "basic")])
    assert len(history(con)) == 1
    assert (s.duplicates, s.no_change) == (1, 1)


def test_late_arriving_change_is_inserted_into_history(con):
    apply_changes(con, CFG, [ch("K1", "I", "2026-01-01T00:00:00Z", 1, "Pune", "basic"),
                             ch("K1", "U", "2026-03-01T00:00:00Z", 3, "Delhi", "basic")])
    s = apply_changes(con, CFG, [ch("K1", "U", "2026-02-01T00:00:00Z", 2, "Pune", "pro")])
    assert s.late_arriving == 1
    assert [(r[0], r[1]) for r in history(con)] == [("Pune", "basic"), ("Pune", "pro"), ("Delhi", "basic")]
    assert history(con)[-1][5] is True and check(con, CFG) == []


def test_delete_closes_current_and_reinsert_starts_again(con):
    apply_changes(con, CFG, [ch("K1", "I", "2026-01-01T00:00:00Z", 1, "Pune", "basic"),
                             ch("K1", "D", "2026-02-01T00:00:00Z", 2)])
    h = history(con)
    assert len(h) == 1 and h[0][4] == datetime(2026, 2, 1) and h[0][5] is False
    s = apply_changes(con, CFG, [ch("K1", "I", "2026-03-01T00:00:00Z", 3, "Goa", "pro")])
    assert s.reinserted_after_delete == 1
    h = history(con)
    assert [(r[0], r[5]) for r in h] == [("Pune", False), ("Goa", True)]
    assert h[0][4] == datetime(2026, 2, 1)                    # the gap while deleted is kept


def test_type1_column_overwrites_all_versions(con):
    apply_changes(con, CFG, [ch("K1", "I", "2026-01-01T00:00:00Z", 1, "Pune", "basic", name="Asha R"),
                             ch("K1", "U", "2026-02-01T00:00:00Z", 2, "Delhi", "basic", name="Asha R")])
    apply_changes(con, CFG, [ch("K1", "U", "2026-03-01T00:00:00Z", 3, "Delhi", "basic", name="Asha Rao")])
    h = history(con)
    assert len(h) == 2                                        # a name fix is not a new version
    assert {r[2] for r in h} == {"Asha Rao"}


def test_same_timestamp_higher_seq_wins(con):
    apply_changes(con, CFG, [ch("K1", "I", "2026-01-01T00:00:00Z", 2, "Delhi", "basic"),
                             ch("K1", "I", "2026-01-01T00:00:00Z", 1, "Pune", "basic")])
    assert [r[0] for r in history(con)] == ["Delhi"]


def test_rerun_is_idempotent_with_and_without_batch_id(con):
    changes = [ch("K1", "I", "2026-01-01T00:00:00Z", 1, "Pune", "basic"),
               ch("K1", "U", "2026-02-01T00:00:00Z", 2, "Delhi", "pro"),
               ch("K2", "I", "2026-01-03T00:00:00Z", 3, "Goa", "basic")]
    apply_changes(con, CFG, changes, batch_id="b1")
    snap = con.execute("SELECT * EXCLUDE (loaded_batch) FROM dim_c ORDER BY id, valid_from").fetchall()
    s = apply_changes(con, CFG, changes, batch_id="b1")
    assert "already loaded" in s.notes[0]
    apply_changes(con, CFG, changes)                          # same rows again, no batch id
    assert con.execute("SELECT * EXCLUDE (loaded_batch) FROM dim_c ORDER BY id, valid_from").fetchall() == snap


def test_reader_rejects_bad_rows_and_keeps_good_ones(tmp_path):
    f = tmp_path / "c.csv"
    f.write_text("op,id,city,plan,name,change_ts,seq\n"
                 "I,K1,Pune,basic,N,2026-01-01T05:30:00+05:30,1\n"
                 "X,K2,Pune,basic,N,2026-01-01T00:00:00Z,2\n"
                 "U,,Pune,basic,N,2026-01-01T00:00:00Z,3\n"
                 "U,K3,Pune,basic,N,yesterday,4\n", encoding="utf-8")
    good, bad = read_changes(f, CFG)
    assert len(good) == 1 and good[0].ts == datetime(2026, 1, 1, 0, 0)   # converted to UTC
    assert [b.source for b in bad] == ["c.csv:3", "c.csv:4", "c.csv:5"]


def test_config_validation():
    with pytest.raises(ValueError):
        TableConfig(table="dim; drop table x", keys=["id"], tracked=["a"])
    with pytest.raises(ValueError):
        TableConfig(table="t", keys=["id"], tracked=["valid_from"])
    with pytest.raises(ValueError):
        TableConfig(table="t", keys=["id"], tracked=["a"], type1=["a"])


def test_check_finds_broken_history(con):
    apply_changes(con, CFG, [ch("K1", "I", "2026-01-01T00:00:00Z", 1, "Pune", "basic")])
    con.execute("INSERT INTO dim_c SELECT * REPLACE ('Goa' AS city) FROM dim_c")   # a second current row
    problems = check(con, CFG)
    assert any("more than one current" in p for p in problems)
    con.execute("UPDATE dim_c SET is_current = false, valid_to = valid_from WHERE city = 'Goa'")
    assert any("empty or negative interval" in p for p in check(con, CFG))


def test_example_end_to_end(tmp_path, capsys):
    db = str(tmp_path / "ex.duckdb")
    args = ["--db", db, "--config", str(EX / "customers.yaml")]
    assert main(args + ["apply", str(EX / "batch1.csv"), str(EX / "batch2.csv")]) == 0
    assert main(args + ["apply", "--strict", str(EX / "batch2.csv")]) == 1        # 2 rejected rows
    con = duckdb.connect(db)
    assert con.execute("SELECT count(*), count(*) FILTER (WHERE is_current) FROM dim_customer").fetchone() == (9, 4)
    c001 = con.execute("SELECT city, plan FROM dim_customer WHERE customer_id='C001' ORDER BY valid_from").fetchall()
    assert c001 == [("Pune", "basic"), ("Pune", "pro"), ("Mumbai", "basic"), ("Mumbai", "pro")]
    assert con.execute("SELECT count(*) FROM scd2_batches").fetchone()[0] == 2
