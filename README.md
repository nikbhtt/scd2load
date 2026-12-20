# scd2load

Apply change-data-capture (CDC) files to **type 2 slowly changing dimension** tables in DuckDB, so every customer, product or account keeps its full history: what it looked like, and from when to when.

It handles the parts that usually go wrong in hand-written SCD2 loads: changes that arrive late, the same change delivered twice, updates that change nothing, deletes followed by re-inserts, and re-running a batch after a failure.

## The problem

A source system (Postgres via Debezium, an ERP export, a SaaS webhook log) emits a stream of inserts, updates and deletes. The warehouse wants one row per version with `valid_from`, `valid_to` and `is_current`, so a report can ask "which plan was this customer on when they placed that order?".

The naive load (close the current row, insert the new one) breaks as soon as data is messy:

- a change from 5 November arrives after the 10 November change has been loaded, and lands on top as if it were the newest;
- a retry delivers the same change twice and creates a duplicate version;
- an update that only touches an untracked column creates a version identical to the previous one;
- a job fails halfway and the re-run applies half the batch twice.

## How it works

For each key touched by a batch, `scd2load` reads that key's existing history, turns it back into a timeline of states (including when it was deleted), merges the new changes in **at their source timestamps**, collapses consecutive identical states, and writes the rebuilt history back. All keys in a batch are written in one transaction.

That one design gives:

- **Late-arriving changes** go into the right place in history; later versions stay as they were.
- **Duplicates** (the same key, timestamp, sequence and after-image) are dropped.
- **No-op updates** do not open a version.
- **Same timestamp:** the change with the higher source sequence number wins.
- **Deletes** close the current version; a later insert starts a new one and the gap stays visible.
- **Type 1 columns** (for example a spelling fix to a name) are overwritten across all versions instead of opening new ones.
- **Idempotent re-runs:** every file is recorded in `scd2_batches` by name and content hash, and loading it again is skipped. Even without that log, applying the same changes again leaves the table unchanged.
- **Bad rows are rejected, not fatal:** unknown ops, missing keys, missing columns and unparseable timestamps are reported with file and line, and the rest of the file still loads (`--strict` makes them fail the run).
- **Integrity check** after every load: one current row per key, no overlapping versions, no empty intervals, `is_current` matching `valid_to`.

## Quick start

```bash
pip install -e ".[dev]"
scd2load --db shop.duckdb --config examples/customers.yaml apply examples/batch1.csv examples/batch2.csv
scd2load --db shop.duckdb --config examples/customers.yaml show C001
scd2load --db shop.duckdb --config examples/customers.yaml check
pytest -q
```

Config (`examples/customers.yaml`):

```yaml
table: dim_customer
keys: [customer_id]
tracked: [email, city, plan]   # a change here opens a new version
type1: [full_name]             # a change here overwrites all versions
ts_column: change_ts           # source time of the change (ISO 8601, stored as UTC)
op_column: op                  # I/U/D, also INSERT/UPDATE/DELETE and Debezium c/u/d/r
seq_column: seq                # source order for ties
```

Change files are CSV or JSON Lines with full after-images (every tracked and type 1 column) for inserts and updates. A delete needs only the key.

## Example

`examples/batch2.csv` contains a late change for customer C001 (dated 5 Nov, after the 10 Nov move to Mumbai was already loaded), an exact duplicate, a name fix, a re-insert of a deleted customer, a bad timestamp and an unknown op. After both batches:

```
1 | 2026-11-01 09:00:00 | 2026-11-05 08:00:00 | False | asha@example.com | Pune   | basic | Asha Rao Kulkarni
2 | 2026-11-05 08:00:00 | 2026-11-10 12:00:00 | False | asha@example.com | Pune   | pro   | Asha Rao Kulkarni
3 | 2026-11-10 12:00:00 | 2026-12-01 10:00:00 | False | asha@example.com | Mumbai | basic | Asha Rao Kulkarni
4 | 2026-12-01 10:00:00 |                     | True  | asha@example.com | Mumbai | pro   | Asha Rao Kulkarni
```

The load summary reports 1 late-arriving change, 1 duplicate, 1 re-insert after delete and 2 rejected rows. Loading `batch2.csv` again does nothing.

## Design choices

- **Rebuild per key instead of patching rows.** Merging a timeline is easier to get right than a set of UPDATE rules, and it only touches keys that changed.
- **Source time, not load time.** `valid_from` is when the change happened at the source, so history is correct even when loads are late.
- **Tracked columns decide versions; the row hash covers only them.** Type 1 columns never create versions.
- **Identifiers are checked, values are bound.** Table and column names must be plain identifiers and are quoted; all values are query parameters.
- **Attributes are stored as text.** CDC feeds mix types; cast in a view where you need numbers or dates.

## Limits

Built for dimensions that fit comfortably in DuckDB (millions of rows, not billions). Changes must be full after-images; partial (patch-style) updates are not merged.

## License

MIT
