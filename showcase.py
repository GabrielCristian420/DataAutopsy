"""Compare repair to a full rebuild using real or synthetic archives."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, ExitStack
from datetime import datetime
import gzip
from http.client import HTTPException, IncompleteRead
from html import escape
import json
import os
from pathlib import Path
import platform
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
import zlib

import autopsy as da
import duckdb

OFFICIAL = "https://data.gharchive.org/"
USER_AGENT = "DataAutopsy/1.0 (public GH Archive portfolio example)"
ROOT = Path(__file__).resolve().parent
PUBLIC_DATASET = "GH Archive public events"
SYNTHETIC_DATASET = "Synthetic demo events (generated locally)"


def publish_archive(partial, target):
    # These are no-replace operations on their respective platforms.
    # A competing downloader may win, but never overwrite its cached bytes.
    try:
        if os.name == "nt":
            partial.rename(target)
        else:
            os.link(partial, target)
    except FileExistsError:
        if not target.is_file():
            raise


class IncompleteDownload(ValueError):
    """The server ended a download before sending the advertised body."""


def retry_delay(error, attempt):
    if isinstance(error, HTTPError):
        if error.code not in (408, 429, 500, 502, 503, 504):
            return None
        retry_after = error.headers.get("Retry-After") if error.headers else None
        if retry_after is not None:
            # Do not retry early when the server asks for a long or dated delay.
            retry_after = retry_after.strip()
            if not retry_after.isascii() or not retry_after.isdecimal() or len(retry_after) > 2:
                return None
            seconds = int(retry_after)
            return seconds if seconds <= 5 else None
    elif isinstance(error, URLError):
        return retry_delay(error.reason, attempt)
    elif not isinstance(error, (IncompleteDownload, IncompleteRead, TimeoutError, ConnectionError)):
        return None
    return 0.25 * (2 ** attempt)


def download(request, partial):
    count = 0
    with urlopen(request, timeout=30) as reply, partial.open("wb") as file:
        # We request the whole archive. A range can itself be a valid gzip member.
        if reply.status != 200 or reply.headers.get("Content-Range") is not None:
            raise ValueError(f"expected a complete HTTP 200 archive: {partial.name}")
        length = reply.headers.get("Content-Length")
        if length is not None:
            if not length.isascii() or not length.isdecimal():
                raise ValueError(f"invalid download length: {partial.name}")
            length = int(length)
            if length > da.MAX_COMPRESSED:
                raise ValueError(f"archive too large: {partial.name}")
        while chunk := reply.read(1024 * 1024):
            count += len(chunk)
            if count > da.MAX_COMPRESSED:
                raise ValueError(f"archive too large: {partial.name}")
            file.write(chunk)
        if count == 0 or (length is not None and count != length):
            raise IncompleteDownload(f"incomplete download: {partial.name}")


def archive_path(cache, stamp, fetch):
    path = cache / da.filename(stamp)
    if path.is_file():
        return path
    if not fetch:
        raise ValueError(f"missing {path}; pass --fetch to download official GH Archive inputs")
    with tempfile.TemporaryDirectory(prefix=".download-", dir=cache) as staging:
        partial = Path(staging) / path.name
        request = Request(OFFICIAL + path.name, headers={"User-Agent": USER_AGENT})
        for attempt in range(3):
            try:
                download(request, partial)
                break
            except (OSError, HTTPException, IncompleteDownload) as error:
                delay = retry_delay(error, attempt)
                if isinstance(error, HTTPError):
                    error.close()
                if delay is None or attempt == 2:
                    if isinstance(error, HTTPException):
                        raise ValueError(f"incomplete download: {path.name}: {error}") from error
                    raise
                time.sleep(delay)
        try:
            with partial.open("rb") as file:
                for _ in da.archive_rows(file):
                    pass
        except (OSError, EOFError, zlib.error, ValueError) as error:
            raise ValueError(f"corrupt download: {path.name}: {error}") from error
        publish_archive(partial, path)
    return path


def peak_rss_bytes():
    if sys.platform.startswith("linux"):
        # VmHWM tracks this exec's address space, unlike the rusage high-water
        # mark which may carry over from the warehouse-seeding parent on Linux.
        try:
            for line in Path("/proc/self/status").read_text(encoding="ascii").splitlines():
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) * 1024
        except (OSError, ValueError, IndexError):
            pass
        return None
    try:
        import resource
    except ImportError:
        return None  # Report unavailable rather than a guessed Windows measurement.
    maximum = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return maximum if sys.platform == "darwin" else maximum * 1024


def worker(config):
    started = time.perf_counter()
    with closing(da.connect(config["db"])) as db:
        stats = [da.ingest(db, da.hour(stamp), Path(path)) for stamp, path in config["sources"]]
        after = da.report(db, da.hour(config["start"]), da.hour(config["end"]))
    elapsed = time.perf_counter() - started
    return {
        "elapsed_seconds": elapsed,
        "peak_rss_bytes": peak_rss_bytes(),
        "files_processed": len(stats),
        "records_processed": sum(record.get("records", 0) for record in stats),
        "updated_metric_hours": sorted({key for record in stats for key in record["rebuilt_hours"]}),
        "report": after,
    }


def measured(root, name, database, hours, paths, start, end):
    config = root / (name + ".json")
    config.write_text(json.dumps({
        "db": str(database), "sources": [(da.label(h), str(p)) for h, p in zip(hours, paths)],
        "start": da.label(start), "end": da.label(end),
    }), encoding="utf-8")
    result = subprocess.run([sys.executable, "-B", str(ROOT / "showcase.py"), "_worker", str(config)],
                            capture_output=True, text=True, timeout=600)
    if result.returncode:
        raise ValueError(f"{name} failed: {result.stderr.strip()[-1500:]}")
    return json.loads(result.stdout)


def verify_raw(paths, start, end, *, expected_digests=None):
    """Independently count archive rows without retaining every ID in Python."""
    from datetime import timezone

    total = 0
    start, end = start.replace(tzinfo=timezone.utc), end.replace(tzinfo=timezone.utc)
    with tempfile.TemporaryDirectory(prefix="dataautopsy-check-") as work, \
            closing(sqlite3.connect(Path(work) / "seen.sqlite")) as db:
        db.execute("PRAGMA cache_size = -8192")
        db.execute("PRAGMA temp_store = FILE")
        db.execute("CREATE TABLE seen (id TEXT PRIMARY KEY, bucket TEXT NOT NULL) WITHOUT ROWID")
        batch = []

        def flush():
            db.executemany("INSERT INTO seen VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET bucket=excluded.bucket", batch)
            batch.clear()

        for path in paths:
            with tempfile.TemporaryFile() as sealed:
                digest = da.archive_copy(path, sealed)
                if expected_digests is not None and digest != expected_digests.get(path.name):
                    raise ValueError(f"source bytes changed before verification: {path.name}")
                with gzip.GzipFile(fileobj=sealed, mode="rb") as file:
                    for line in file:
                        total += 1
                        event = json.loads(line)
                        if (event.get("public", True) is True and event["type"] == "PullRequestEvent"
                                and event["payload"]["action"] == "opened"):
                            timestamp = event["created_at"]
                            stamp = datetime.fromisoformat(timestamp.removesuffix("Z") + "+00:00"
                                                           if timestamp.endswith("Z") else timestamp)
                            if start <= stamp < end:
                                utc = stamp.astimezone(timezone.utc).replace(tzinfo=None)
                                batch.append((event["id"], utc.isoformat(timespec="hours") + ":00Z"))
                                if len(batch) >= 4096:
                                    flush()
        flush()
        return total, Counter(dict(db.execute("SELECT bucket, count(*) FROM seen GROUP BY bucket")))


@contextmanager
def stage_output(destination):
    """Publish on success, after the caller has cleaned up its working databases."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".dataautopsy-", dir=destination.parent))
    try:
        yield staging
        if os.path.lexists(destination):
            raise ValueError(f"output already exists: {destination}")
        staging.rename(destination)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def publish(artifacts, destination):
    with stage_output(destination) as staging:
        shutil.copytree(artifacts, staging, dirs_exist_ok=True)


def export_parquet(destination, before, after):
    with closing(da.connect(":memory:")) as db:
        db.execute("""CREATE TABLE report (
            snapshot VARCHAR, event_hour TIMESTAMP, source_present BOOLEAN,
            source_sha256 VARCHAR, opened_pr BIGINT)""")
        db.executemany("INSERT INTO report VALUES (?, ?, ?, ?, ?)", [
            (name, da.hour(row["hour"]), row["source_sha256"] is not None,
             row["source_sha256"], row["opened_pr"])
            for name, result in (("before", before), ("after", after)) for row in result["hours"]
        ])
        db.execute("COPY (SELECT * FROM report ORDER BY snapshot, event_hour) TO ? (FORMAT PARQUET)",
                   [str(destination)])


def summarize(trials):
    elapsed = [trial["elapsed_seconds"] for trial in trials]
    memory = [trial["peak_rss_bytes"] for trial in trials if trial["peak_rss_bytes"] is not None]
    return {"median_seconds": statistics.median(elapsed),
            "median_peak_rss_bytes": statistics.median(memory) if memory else None,
            "trials": [{key: value for key, value in run.items() if key != "report"} for run in trials]}


def render(result):
    before, after = result["before"], result["after"]
    change = result["comparison"]
    speed = result["benchmark"]
    missing = ", ".join(escape(hour) for hour in change["recovered_source_hours"])
    delta_hours = {row["hour"]: row["delta"] for row in change["changed_metric_hours"]}
    body = []
    for old, new in zip(before["hours"], after["hours"]):
        stamp = old["hour"]
        repaired = stamp in change["recovered_source_hours"]
        delta = delta_hours.get(stamp, 0)
        status = "Recovered input" if repaired else "Present"
        before_value = f'{old["opened_pr"]:,}' if old["source_sha256"] else f'{old["opened_pr"]:,} (incomplete)'
        body.append(
            f'<tr class="{"recovered" if repaired else ""}"><th scope="row">{escape(stamp)}</th>'
            f'<td>{status}</td><td>{before_value}</td><td>{new["opened_pr"]:,}</td>'
            f'<td>{delta:+,}</td></tr>')
    lineage = result["repair_evidence"]
    effects = []
    for row in lineage["metric_hours"]:
        suffix = "" if before["start"] <= row["hour"] < before["end_exclusive"] else " (outside this report)"
        effects.append(f'<li>{escape(row["hour"])}: +{row["opened_pr"]:,}{suffix}</li>')
    lineage_effects = ("<ul>" + "".join(effects) + "</ul>") if effects else "<p>No metric buckets changed.</p>"
    timing = [speed[name]["median_seconds"] for name in ("repair", "rebuild")]
    ratio = f"{timing[1] / timing[0]:.1f}×" if timing[0] else "n/a"
    return (ROOT / "report-template.html").read_text(encoding="utf-8").format(
        sample_note=('<p class="muted">Synthetic sample. Timings are illustrative, not a performance benchmark.</p>'
                     if result["dataset"] == SYNTHETIC_DATASET else ""),
        window=f'{escape(before["start"])} to {escape(before["end_exclusive"])}',
        before=f'{change["before"]:,}', after=f'{change["after"]:,}', delta=f'{change["delta"]:+,}',
        recovered=missing,
        lineage_archive=escape(lineage["archive"]), lineage_hash=escape(lineage["sha256"]),
        lineage_records=f'{lineage["records"]:,}', lineage_selected=f'{lineage["selected"]:,}',
        lineage_inserted=f'{lineage["inserted"]:,}', lineage_duplicates=f'{lineage["duplicates"]:,}',
        lineage_effects=lineage_effects,
        rows="\n".join(body), speedup=ratio, repair=f"{timing[0]:.3f}s",
        rebuild=f"{timing[1]:.3f}s", files=speed["rebuild"]["trials"][0]["files_processed"],
        repeat=len(speed["repair"]["trials"]),
        source=(escape(SYNTHETIC_DATASET) if result["dataset"] == SYNTHETIC_DATASET
                else '<a href="https://www.gharchive.org/">GH Archive public events</a>'),
        records=f'{result["independent_check"]["source_records"]:,}',
    )


def synthetic_showcase(out, repeat):
    """Run the same pipeline with four deterministic, disposable source files."""
    start = da.hour("2024-12-31T23:00Z")
    first = da.sample("first", start)
    hours = [start + i * da.HOUR for i in range(4)]
    archives = [
        [first],
        [first, da.sample("late", start)],
        [da.sample("closed", hours[2], action="closed")],
        [da.sample("last", hours[3])],
    ]
    with tempfile.TemporaryDirectory(prefix="dataautopsy-sample-") as directory:
        cache = Path(directory)
        for stamp, rows in zip(hours, archives):
            da.fixture(cache / da.filename(stamp), rows)
        options = argparse.Namespace(cache=cache, out=out, fetch=False, start=da.label(start),
                                     hours=len(hours), skip=1, repeat=repeat)
        return run(options, synthetic=True)


def run(options, *, synthetic=False):
    start = da.hour(options.start)
    if not 2 <= options.hours <= 168 or not 1 <= options.repeat <= 5:
        raise ValueError("use 2–168 hours and 1–5 repeats")
    end = start + options.hours * da.HOUR
    hours = da.hour_range(start, end)
    omitted = options.skip if options.skip is not None else len(hours) // 2
    if not 0 <= omitted < options.hours:
        raise ValueError("--skip is a zero-based hour index within the window")
    if os.path.lexists(options.out):
        raise ValueError(f"output already exists: {options.out}")
    cache = options.cache.resolve()
    if cache.is_relative_to(options.out.resolve()):
        raise ValueError("the archive cache must not be inside the output folder")
    if options.fetch:
        cache.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(max_workers=4) as pool:
        paths = list(pool.map(lambda stamp: archive_path(cache, stamp, options.fetch), hours))

    with ExitStack() as publication, tempfile.TemporaryDirectory() as work:
        root = Path(work)
        seed = root / "seed.duckdb"
        with closing(da.connect(seed)) as db:
            for index, (stamp, path) in enumerate(zip(hours, paths)):
                if index != omitted:
                    da.ingest(db, stamp, path)
            before = da.snapshot(db, "before", start, end)
        repair_runs, rebuild_runs = [], []
        expected = None
        evidence = None
        for index in range(options.repeat):
            repair_db = root / "repair.duckdb"
            rebuild_db = root / "rebuild.duckdb"
            shutil.copyfile(seed, repair_db)  # Existing warehouse, not part of incremental timing.
            def repair():
                return measured(root, "repair", repair_db, [hours[omitted]], [paths[omitted]], start, end)
            def rebuild():
                return measured(root, "rebuild", rebuild_db, hours, paths, start, end)
            # Alternate execution order to limit warm-cache ordering bias.
            if index % 2:
                baseline, incremental = rebuild(), repair()
            else:
                incremental, baseline = repair(), rebuild()
            repaired = incremental["report"]
            if repaired != baseline["report"] or (expected is not None and repaired != expected):
                raise ValueError("repair report differs from the full rebuild")
            expected = repaired
            repair_runs.append(incremental)
            rebuild_runs.append(baseline)
            with closing(da.connect(repair_db)) as db:
                current_evidence = da.explain_source(db, hours[omitted])
                if evidence is not None and current_evidence != evidence:
                    raise ValueError("archive lineage differs across repair trials")
                evidence = current_evidence
                if da.saved(db, "before") != before:
                    raise ValueError("repair modified the historical snapshot")
                repeat_result = da.ingest(db, hours[omitted], paths[omitted])
                if repeat_result["status"] != "already_loaded" or da.report(db, start, end) != repaired:
                    raise ValueError("repeated input changed results")
            repair_db.unlink()
            rebuild_db.unlink()
        digests = {da.filename(da.hour(row["hour"])): row["source_sha256"]
                   for row in expected["hours"]}
        source_records, expected_hours = verify_raw(paths, start, end, expected_digests=digests)
        expected_count = sum(expected_hours.values())
        actual_hours = Counter({row["hour"]: row["opened_pr"] for row in expected["hours"]})
        if (expected["value"] != expected_count or actual_hours != expected_hours
                or source_records != rebuild_runs[0]["records_processed"]):
            raise ValueError("independent archive scan disagrees with warehouse")
        comparison = da.compare(before, expected)
        lineage_deltas = [{"hour": row["hour"], "delta": row["opened_pr"]}
                          for row in evidence["metric_hours"] if start <= da.hour(row["hour"]) < end]
        if lineage_deltas != comparison["changed_metric_hours"]:
            raise ValueError("repaired archive lineage disagrees with the historical report diff")
        result = {
            "dataset": SYNTHETIC_DATASET if synthetic else PUBLIC_DATASET,
            "before": before, "after": expected, "comparison": comparison,
            "repair_evidence": evidence,
            "independent_check": {"source_records": source_records, "unique_opened_pr": expected_count},
            "benchmark": {"repair": summarize(repair_runs), "rebuild": summarize(rebuild_runs),
                          "python": platform.python_version(), "duckdb": duckdb.__version__,
                          "platform": f"{platform.system()} {platform.machine()}",
                          "settings": {"duckdb_memory_limit": "256MB", "threads": 2},
                          "measurement": "Fresh processes, warm file cache possible; download, seed, copy and independent check excluded."},
        }
        artifact_dir = publication.enter_context(stage_output(options.out))
        (artifact_dir / "report.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        (artifact_dir / "report.html").write_text(render(result), encoding="utf-8")
        export_parquet(artifact_dir / "hourly.parquet", before, expected)
    return result


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "_worker":
        config = json.loads(Path(sys.argv[2]).read_text(encoding="utf-8"))
        print(json.dumps(worker(config)))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path)
    parser.add_argument("--out", type=Path, default=Path("out"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--fetch", action="store_true", help="download missing official archives")
    mode.add_argument("--synthetic", action="store_true", help="run a guided offline sample with generated events")
    parser.add_argument("--start")
    parser.add_argument("--hours", type=int)
    parser.add_argument("--skip", type=int, help="zero-based source hour to hold back")
    parser.add_argument("--repeat", type=int)
    args = parser.parse_args()
    if args.synthetic and any(value is not None for value in (args.cache, args.start, args.hours, args.skip)):
        parser.error("--synthetic uses a fixed sample; omit --cache, --start, --hours and --skip")
    try:
        if args.synthetic:
            repeat = args.repeat if args.repeat is not None else 1
            result = synthetic_showcase(args.out, repeat)
        else:
            args.cache = args.cache if args.cache is not None else Path("archives")
            args.start = args.start if args.start is not None else "2015-01-01T14:00Z"
            args.hours = args.hours if args.hours is not None else 3
            args.repeat = args.repeat if args.repeat is not None else 3
            result = run(args)
    except (OSError, EOFError, ValueError, OverflowError, duckdb.Error, sqlite3.Error, subprocess.TimeoutExpired) as error:
        parser.exit(2, f"data-autopsy: {error}\n")
    print(f'{result["comparison"]["before"]:,} -> {result["comparison"]["after"]:,} opened PRs')
    print(f'Saved {args.out / "report.html"}, report.json and hourly.parquet')


if __name__ == "__main__":
    main()
