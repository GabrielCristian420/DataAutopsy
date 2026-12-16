"""DataAutopsy: trace PR-count changes back to UTC archive inputs."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from functools import cache
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import zlib

import duckdb

HOUR = timedelta(hours=1)
MAX_REPORT_HOURS = 744
BATCH = 4096
MAX_LINE = 16 * 1024 * 1024
MAX_COMPRESSED = 256 * 1024 * 1024
MAX_EXPANDED = 2 * 1024 * 1024 * 1024
SCHEMA = """
CREATE TABLE IF NOT EXISTS archive_hours (
    source_hour TIMESTAMP PRIMARY KEY, sha256 VARCHAR NOT NULL,
    records BIGINT NOT NULL, selected BIGINT NOT NULL);
CREATE TABLE IF NOT EXISTS pr_events (
    event_id VARCHAR PRIMARY KEY, event_time TIMESTAMP NOT NULL,
    repo VARCHAR NOT NULL, source_hour TIMESTAMP NOT NULL);
CREATE TABLE IF NOT EXISTS hourly_pr (
    event_hour TIMESTAMP PRIMARY KEY, opened_pr BIGINT NOT NULL);
CREATE TABLE IF NOT EXISTS snapshots (
    name VARCHAR PRIMARY KEY, report JSON NOT NULL);
"""


def hour(text):
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:00Z", text):
        raise ValueError("use a UTC hour like 2015-01-01T14:00Z")
    return datetime.strptime(text, "%Y-%m-%dT%H:00Z")


def label(stamp):
    return stamp.isoformat(timespec="minutes") + "Z"


def filename(stamp):
    return f"{stamp.date()}-{stamp.hour}.json.gz"


def hour_range(start, end):
    size = (end - start) // HOUR
    if not 1 <= size <= MAX_REPORT_HOURS:
        raise ValueError(f"report must span 1 to {MAX_REPORT_HOURS} hours")
    return [start + n * HOUR for n in range(size)]



WAREHOUSE_TABLES = ("archive_hours", "pr_events", "hourly_pr", "snapshots")


def warehouse_shape(db):
    catalog_filter = """
        WHERE database_name = current_database() AND schema_name = 'main'
          AND table_name IN (?, ?, ?, ?)
    """
    columns = db.execute("""
        SELECT table_name, column_name, data_type, is_nullable, column_default
        FROM duckdb_columns()
    """ + catalog_filter + " ORDER BY table_name, column_index", WAREHOUSE_TABLES).fetchall()
    constraints = db.execute("""
        SELECT table_name, constraint_type, constraint_text
        FROM duckdb_constraints()
    """ + catalog_filter + " ORDER BY ALL", WAREHOUSE_TABLES).fetchall()
    return tuple(columns), tuple(constraints)


@cache
def expected_warehouse_shape():
    # Keep one schema definition and let this DuckDB version normalize its types
    # and constraints. No marker or rewrite is needed for existing warehouses.
    with duckdb.connect(":memory:", config={"threads": 1}) as reference:
        reference.execute(SCHEMA)
        return warehouse_shape(reference)


def connect(path, *, read_only=False):
    db = duckdb.connect(str(path), read_only=read_only,
                        config={"threads": 2, "memory_limit": "256MB"})
    try:
        objects = db.execute("""
            SELECT table_schema, table_name, table_type
            FROM information_schema.tables
            WHERE table_catalog = current_database()
        """).fetchall()
        warehouse_tables = {("main", name, "BASE TABLE")
                            for name in WAREHOUSE_TABLES}
        if warehouse_tables.issubset(objects) and warehouse_shape(db) == expected_warehouse_shape():
            return db
        if objects or read_only:
            raise ValueError(f"{path} is not a DataAutopsy warehouse; use a different --db path")
        # A catalog can contain user objects even with no tables or views.
        has_other_objects = db.execute("""
            SELECT EXISTS (SELECT 1 FROM duckdb_schemas()
                           WHERE database_name = current_database() AND NOT internal)
                OR EXISTS (SELECT 1 FROM duckdb_sequences()
                           WHERE database_name = current_database())
                OR EXISTS (SELECT 1 FROM duckdb_functions()
                           WHERE database_name = current_database() AND NOT internal)
                OR EXISTS (SELECT 1 FROM duckdb_types()
                           WHERE database_name = current_database() AND NOT internal)
        """).fetchone()[0]
        if has_other_objects:
            raise ValueError(f"{path} is not a DataAutopsy warehouse; use a different --db path")
        with transaction(db):
            db.execute(SCHEMA)
        return db
    except BaseException:
        db.close()
        raise


@contextmanager
def transaction(db):
    db.execute("BEGIN")
    try:
        yield
        db.execute("COMMIT")
    except BaseException:
        # A Ctrl+C is not an Exception. Roll back it too, without masking the
        # original error if the engine already aborted the transaction.
        try:
            db.execute("ROLLBACK")
        except duckdb.Error:
            pass
        raise


def archive_copy(source, destination):
    if not source.is_file():
        raise ValueError(f"expected a regular archive file: {source}")
    digest = hashlib.sha256()
    total = 0
    # O_NONBLOCK prevents a swapped-in pipe from blocking open on POSIX.
    def open_archive(path, flags):
        fd = os.open(path, flags | getattr(os, "O_NONBLOCK", 0))
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ValueError(f"expected a regular archive file: {source}")
            return fd
        except BaseException:
            os.close(fd)
            raise

    with open(source, "rb", opener=open_archive) as stream:
        before = os.fstat(stream.fileno())
        while chunk := stream.read(1024 * 1024):
            total += len(chunk)
            if total > MAX_COMPRESSED:
                raise ValueError("compressed archive exceeds the 256 MiB v0 input limit")
            destination.write(chunk)
            digest.update(chunk)
        after = os.fstat(stream.fileno())
        if ((before.st_size, before.st_mtime_ns, before.st_ctime_ns)
                != (after.st_size, after.st_mtime_ns, after.st_ctime_ns)):
            raise ValueError(f"source archive changed while reading: {source}")
    destination.seek(0)
    return digest.hexdigest()


def strict_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON field: {key!r}")
        result[key] = value
    return result


def invalid_constant(token):
    raise ValueError(f"invalid JSON number: {token}")


def archive_rows(source):
    records, expanded = 0, 0
    with gzip.GzipFile(fileobj=source, mode="rb") as zipped:
        while raw := zipped.readline(MAX_LINE + 1):
            records += 1
            expanded += len(raw)
            if expanded > MAX_EXPANDED:
                raise ValueError(f"line {records}: expanded archive exceeds the 2 GiB input limit")
            if len(raw) > MAX_LINE:
                raise ValueError(f"line {records}: event exceeds 16 MiB")
            try:
                entry = json.loads(raw, object_pairs_hook=strict_object, parse_constant=invalid_constant)
                if not isinstance(entry, dict) or not isinstance(entry.get("type"), str) or not entry["type"].strip():
                    raise ValueError("invalid event record")
                public = entry.get("public", True)
                if not isinstance(public, bool):
                    raise ValueError("public must be a boolean")
                key = entry.get("id")
                if not isinstance(key, str) or not key.strip():
                    raise ValueError("invalid event ID")
                raw_time = entry.get("created_at")
                if not isinstance(raw_time, str):
                    raise ValueError("invalid event timestamp")
                stamp = datetime.fromisoformat(raw_time[:-1] + "+00:00" if raw_time.endswith("Z") else raw_time)
                if stamp.tzinfo is None:
                    raise ValueError("event timestamp has no timezone")
                stamp = stamp.astimezone(timezone.utc).replace(tzinfo=None)
                key.encode("utf-8")
                if entry["type"] != "PullRequestEvent":
                    yield len(raw), None
                    continue
                payload = entry.get("payload")
                action = payload.get("action") if isinstance(payload, dict) else None
                if not isinstance(action, str) or not action.strip():
                    raise ValueError("invalid pull request action")
                if action != "opened":
                    yield len(raw), None
                    continue
                repo = entry["repo"]["name"]
                if not isinstance(repo, str) or not repo.strip():
                    raise ValueError("invalid repository")
                repo.encode("utf-8")
            except (ValueError, KeyError, TypeError, OverflowError, RecursionError) as error:
                raise ValueError(f"line {records}: {error}") from error
            yield len(raw), (key, stamp, repo) if public else None
    if records == 0:
        raise ValueError("GH Archive hour contains no records")


def stage_archive(db, source):
    batch = []
    records, selected, batch_bytes = 0, 0, 0

    def append():
        if batch:
            ids, times, repos = zip(*batch)
            db.execute("""
                INSERT INTO staged_events
                SELECT unnest(?::VARCHAR[]), unnest(?::TIMESTAMP[]), unnest(?::VARCHAR[])
            """, [list(ids), list(times), list(repos)])
            batch.clear()

    for size, event in archive_rows(source):
        records += 1
        if event is None:
            continue
        if batch and batch_bytes + size > MAX_LINE:
            append()
            batch_bytes = 0
        batch.append(event)
        batch_bytes += size
        selected += 1
        if len(batch) >= BATCH:
            append()
            batch_bytes = 0
    append()
    return records, selected


def validate_archive_name(source_hour, path):
    expected = filename(source_hour)
    if path.name != expected:
        raise ValueError(f"expected source file named {expected}")


def ingest(db, source_hour, path):
    validate_archive_name(source_hour, path)
    with tempfile.TemporaryFile() as copy:
        checksum = archive_copy(path, copy)
        with transaction(db):
            previous = db.execute(
                "SELECT sha256 FROM archive_hours WHERE source_hour = ?", [source_hour]
            ).fetchone()
            if previous:
                if previous[0] != checksum:
                    raise ValueError("this hour is already loaded from different bytes; source replacement is not supported")
                return {"status": "already_loaded", "source_hour": label(source_hour),
                        "inserted": 0, "rebuilt_hours": []}
            db.execute("CREATE TEMP TABLE staged_events (event_id VARCHAR, event_time TIMESTAMP, repo VARCHAR)")
            try:
                records, selected = stage_archive(db, copy)
            except (OSError, EOFError, zlib.error, ValueError) as error:
                raise ValueError(f"{path.name}: {error}") from error
            conflict = db.execute("""
                SELECT event_id FROM staged_events
                GROUP BY event_id HAVING COUNT(DISTINCT (event_time, repo)) > 1
                UNION ALL
                SELECT s.event_id FROM staged_events s JOIN pr_events p USING (event_id)
                WHERE s.event_time <> p.event_time OR s.repo <> p.repo
                LIMIT 1
            """).fetchone()
            if conflict:
                raise ValueError(f"event ID {conflict[0]} has conflicting data")
            db.execute("""
                CREATE TEMP TABLE fresh_events AS
                SELECT DISTINCT s.event_id, s.event_time, s.repo
                FROM staged_events s ANTI JOIN pr_events p USING (event_id)
            """)
            db.execute("""
                CREATE TEMP TABLE hourly_delta AS
                SELECT date_trunc('hour', event_time) AS event_hour, count(*) AS opened_pr
                FROM fresh_events GROUP BY 1
            """)
            affected = db.execute("SELECT event_hour FROM hourly_delta ORDER BY 1").fetchall()
            inserted = db.execute("SELECT COALESCE(sum(opened_pr), 0) FROM hourly_delta").fetchone()[0]
            db.execute("""
                INSERT INTO pr_events
                SELECT event_id, event_time, repo, ? FROM fresh_events
            """, [source_hour])
            db.execute("""
                INSERT INTO hourly_pr SELECT event_hour, opened_pr FROM hourly_delta
                ON CONFLICT(event_hour) DO UPDATE
                SET opened_pr = hourly_pr.opened_pr + excluded.opened_pr
            """)
            db.execute("INSERT INTO archive_hours VALUES (?, ?, ?, ?)",
                       [source_hour, checksum, records, selected])
            db.execute("DROP TABLE staged_events; DROP TABLE fresh_events; DROP TABLE hourly_delta")
    return {"status": "loaded", "source_hour": label(source_hour), "sha256": checksum,
            "records": records, "selected": selected, "inserted": inserted,
            "duplicates": selected - inserted, "rebuilt_hours": [label(row[0]) for row in affected]}


def explain_source(db, source_hour):
    """Trace one source archive to the metric buckets it first contributed to."""
    rows = db.execute("""
        SELECT a.sha256, a.records, a.selected, e.event_hour, e.opened_pr
        FROM archive_hours a
        LEFT JOIN (
            SELECT date_trunc('hour', event_time) AS event_hour, count(*) AS opened_pr
            FROM pr_events WHERE source_hour = ?
            GROUP BY 1
        ) e ON TRUE
        WHERE a.source_hour = ?
        ORDER BY e.event_hour
    """, [source_hour, source_hour]).fetchall()
    if not rows:
        raise ValueError(f"source archive not loaded: {label(source_hour)}")
    digest, records, selected, _, _ = rows[0]
    buckets = [{"hour": label(stamp), "opened_pr": count}
               for _, _, _, stamp, count in rows if stamp is not None]
    inserted = sum(row["opened_pr"] for row in buckets)
    return {
        "source_hour": label(source_hour), "archive": filename(source_hour), "sha256": digest,
        "records": records, "selected": selected, "inserted": inserted,
        "duplicates": selected - inserted, "metric_hours": buckets,
    }


def report(db, start, end):
    hours = hour_range(start, end)
    rows = db.execute("""
        SELECT h.event_hour, a.sha256, COALESCE(p.opened_pr, 0)
        FROM unnest(?::TIMESTAMP[]) h(event_hour)
        LEFT JOIN archive_hours a ON h.event_hour = a.source_hour
        LEFT JOIN hourly_pr p USING (event_hour)
        ORDER BY 1
    """, [hours]).fetchall()
    breakdown = [{"hour": label(stamp), "source_sha256": checksum, "opened_pr": count}
                 for stamp, checksum, count in rows]
    missing = [row["hour"] for row in breakdown if row["source_sha256"] is None]
    return {"start": label(start), "end_exclusive": label(end), "metric": "opened_pr",
            "value": sum(row["opened_pr"] for row in breakdown),
            "complete_expected_inputs": not missing, "missing_source_hours": missing,
            "hours": breakdown}


def validate_snapshot_name(name):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,60}", name):
        raise ValueError("snapshot name must have 1–60 letters, digits, underscores or hyphens")


def snapshot(db, name, start, end):
    validate_snapshot_name(name)
    with transaction(db):
        if db.execute("SELECT 1 FROM snapshots WHERE name = ?", [name]).fetchone():
            raise ValueError(f"snapshot already exists: {name}")
        current = report(db, start, end)
        db.execute("INSERT INTO snapshots VALUES (?, ?)", [name, json.dumps(current)])
    return current


def saved(db, name):
    row = db.execute("SELECT report FROM snapshots WHERE name = ?", [name]).fetchone()
    if row is None:
        raise ValueError(f"snapshot not found: {name}")
    return json.loads(row[0])


def compare(before, after):
    if any(before[key] != after[key] for key in ("start", "end_exclusive", "metric")):
        raise ValueError("compare snapshots of the same metric and UTC window")
    recovered = sorted(set(before["missing_source_hours"]) - set(after["missing_source_hours"]))
    lost = sorted(set(after["missing_source_hours"]) - set(before["missing_source_hours"]))
    changed = [{"hour": a["hour"], "delta": b["opened_pr"] - a["opened_pr"]}
               for a, b in zip(before["hours"], after["hours"]) if a["opened_pr"] != b["opened_pr"]]
    return {"before": before["value"], "after": after["value"], "delta": after["value"] - before["value"],
            "recovered_source_hours": recovered, "new_missing_source_hours": lost,
            "changed_metric_hours": changed, "remaining_missing_source_hours": after["missing_source_hours"]}


def fixture(path, records):
    with path.open("wb") as raw, gzip.GzipFile(fileobj=raw, filename="", mode="wb", mtime=0) as file:
        for record in records:
            file.write((json.dumps(record) + "\n").encode())


def sample(key, stamp, action="opened", repo="demo/project"):
    return {"type": "PullRequestEvent", "id": key, "created_at": label(stamp),
            "repo": {"name": repo}, "payload": {"action": action}}


def demo():
    start = hour("2015-01-01T14:00Z")
    missing, last = start + HOUR, start + 2 * HOUR
    with tempfile.TemporaryDirectory() as folder, connect(":memory:") as db:
        base = Path(folder)
        for stamp, events in [(start, [sample("a", start)]),
                              (last, [sample("c", last), sample("a", start)]),
                              (missing, [sample("b", missing), sample("b", missing)])]:
            fixture(base / filename(stamp), events)
        ingest(db, start, base / filename(start))
        ingest(db, last, base / filename(last))
        before = snapshot(db, "before", start, last + HOUR)
        repair = ingest(db, missing, base / filename(missing))
        repeat = ingest(db, missing, base / filename(missing))
        after = snapshot(db, "after", start, last + HOUR)
        return {"dataset": "synthetic demo", "comparison": compare(before, after),
                "repair": repair, "repeated_input": repeat["status"],
                "old_snapshot_unchanged": saved(db, "before") == before}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="autopsy.duckdb")
    subs = parser.add_subparsers(dest="command", required=True)
    command = subs.add_parser("ingest")
    command.add_argument("hour")
    command.add_argument("archive", type=Path)
    for name in ("report", "snapshot"):
        command = subs.add_parser(name)
        if name == "snapshot":
            command.add_argument("name")
        command.add_argument("start")
        command.add_argument("end")
    subs.add_parser("demo")
    subs.add_parser("show").add_argument("name")
    subs.add_parser("explain-source", help="trace a loaded archive to affected metric hours").add_argument("hour")
    command = subs.add_parser("diff")
    command.add_argument("before")
    command.add_argument("after")
    args = parser.parse_args()
    try:
        if args.command == "demo":
            out = demo()
        else:
            if args.command in ("ingest", "explain-source"):
                source_hour = hour(args.hour)
            if args.command == "ingest":
                validate_archive_name(source_hour, args.archive)
            if args.command == "snapshot":
                validate_snapshot_name(args.name)
            if args.command in ("report", "snapshot"):
                start, end = hour(args.start), hour(args.end)
                hour_range(start, end)
            with connect(args.db, read_only=args.command in ("report", "show", "diff", "explain-source")) as db:
                if args.command == "ingest":
                    out = ingest(db, source_hour, args.archive)
                elif args.command == "report":
                    out = report(db, start, end)
                elif args.command == "snapshot":
                    out = snapshot(db, args.name, start, end)
                elif args.command == "explain-source":
                    out = explain_source(db, source_hour)
                elif args.command == "show":
                    out = saved(db, args.name)
                else:
                    out = compare(saved(db, args.before), saved(db, args.after))
        print(json.dumps(out, indent=2))
    except KeyboardInterrupt:
        parser.exit(130, "data-autopsy: interrupted\n")
    except (ValueError, OSError, EOFError, duckdb.Error) as error:
        parser.exit(2, f"data-autopsy: {error}\n")


if __name__ == "__main__":
    main()
