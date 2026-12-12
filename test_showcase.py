from argparse import Namespace
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import gzip
import hashlib
from http.client import IncompleteRead
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

import duckdb

import autopsy as da
import showcase as sc


class Response(io.BytesIO):
    def __init__(self, value, length=None, *, status=200):
        super().__init__(value)
        self.status = status
        self.headers = {} if length is None else {"Content-Length": str(length)}


class ShowcaseTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.cache = self.root / "cache"
        self.cache.mkdir()
        self.start = da.hour("2024-12-31T23:00Z")

    def options(self, **edits):
        data = {"cache": self.cache, "out": self.root / "out", "fetch": False,
                "start": da.label(self.start), "hours": 3, "skip": 1, "repeat": 2}
        data.update(edits)
        return Namespace(**data)

    def inputs(self):
        for index in range(3):
            stamp = self.start + index * da.HOUR
            da.fixture(self.cache / da.filename(stamp), [da.sample(str(index), stamp)])

    def test_end_to_end_same_result_repair_and_rebuild_and_parquet(self):
        self.inputs()
        args = self.options()
        result = sc.run(args)
        self.assertEqual(result["comparison"]["delta"], 1)
        self.assertEqual(result["independent_check"], {"source_records": 3, "unique_opened_pr": 3})
        self.assertEqual([x["files_processed"] for x in result["benchmark"]["repair"]["trials"]], [1, 1])
        self.assertEqual([x["files_processed"] for x in result["benchmark"]["rebuild"]["trials"]], [3, 3])
        self.assertEqual(json.loads((args.out / "report.json").read_text(encoding="utf-8")), result)
        html = (args.out / "report.html").read_text(encoding="utf-8")
        self.assertIn('Recovered input</td>', html)
        self.assertIn('2025-01-01T00:00Z', html)
        with duckdb.connect() as db:
            rows = db.execute("""
                SELECT snapshot, count(*), count(*) FILTER (WHERE NOT source_present), sum(opened_pr)
                FROM read_parquet(?) GROUP BY snapshot ORDER BY snapshot
            """, [str(args.out / "hourly.parquet")]).fetchall()
        self.assertEqual(rows, [("after", 3, 0, 3), ("before", 3, 1, 2)])
        with self.assertRaisesRegex(ValueError, "already exists"):
            sc.run(args)

    def test_synthetic_cli_uses_real_pipeline_without_touching_user_cache(self):
        script = Path(sc.__file__)
        out = self.root / "sample"
        marker = self.cache / "keep"
        marker.write_bytes(b"untouched")
        cmd = [sys.executable, "-B", str(script), "--synthetic", "--out", str(out)]
        run = subprocess.run(cmd, cwd=self.root, capture_output=True, timeout=60, text=True)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn("2 -> 3 opened PRs", run.stdout)
        data = json.loads((out / "report.json").read_text(encoding="utf-8"))
        self.assertEqual(data["dataset"], sc.SYNTHETIC_DATASET)
        self.assertEqual(data["comparison"]["changed_metric_hours"],
                         [{"hour": "2024-12-31T23:00Z", "delta": 1}])
        self.assertEqual(data["comparison"]["recovered_source_hours"], ["2025-01-01T00:00Z"])
        self.assertEqual(data["independent_check"], {"source_records": 5, "unique_opened_pr": 3})
        html = (out / "report.html").read_text(encoding="utf-8")
        self.assertIn(sc.SYNTHETIC_DATASET, html)
        self.assertIn("Trace the correction to its source", html)
        self.assertIn("1 discarded as duplicates", html)
        evidence = data["repair_evidence"]
        self.assertEqual(evidence["archive"], "2025-01-01-0.json.gz")
        self.assertEqual((evidence["records"], evidence["selected"], evidence["inserted"],
                          evidence["duplicates"]), (2, 2, 1, 1))
        self.assertEqual(evidence["sha256"], data["after"]["hours"][1]["source_sha256"])
        self.assertIn(evidence["sha256"], html)
        self.assertNotIn("gharchive.org", html.lower())
        with duckdb.connect() as db:
            rows = db.execute("""
                SELECT snapshot, source_present, opened_pr
                FROM read_parquet(?) ORDER BY snapshot, event_hour
            """, [str(out / "hourly.parquet")]).fetchall()
        self.assertEqual(rows, [
            ("after", True, 2), ("after", True, 0), ("after", True, 0), ("after", True, 1),
            ("before", True, 1), ("before", False, 0), ("before", True, 0), ("before", True, 1),
        ])
        for flags in ([], ["--fetch"], ["--cache", str(self.cache)], ["--hours", "4"]):
            with self.subTest(flags=flags):
                rejected = subprocess.run(cmd + flags, cwd=self.root, capture_output=True,
                                          timeout=30, text=True)
                self.assertEqual(rejected.returncode, 2)
        self.assertEqual(marker.read_bytes(), b"untouched")
        self.assertEqual(list(self.cache.iterdir()), [marker])
        self.assertFalse((self.root / "archives").exists())
        self.assertEqual(json.loads((out / "report.json").read_text(encoding="utf-8")), data)

    def test_recovered_source_can_update_another_hour_or_leave_counts_unchanged(self):
        self.inputs()
        missing = self.start + da.HOUR
        source = self.cache / da.filename(missing)
        for scenario, records, value in (
            ("same_counts", [da.sample("0", self.start)], 0),
            ("different_hour", [da.sample("new", self.start)], 1),
        ):
            with self.subTest(scenario=scenario):
                da.fixture(source, records)
                result = sc.run(self.options(out=self.root / scenario, repeat=1))
                change = result["comparison"]
                self.assertEqual(change["recovered_source_hours"], [da.label(missing)])
                self.assertEqual(change["delta"], value)
                expected = [{"hour": da.label(self.start), "delta": 1}] if value else []
                self.assertEqual(change["changed_metric_hours"], expected)
                self.assertTrue(result["after"]["complete_expected_inputs"])

    def test_lineage_labels_affected_hours_outside_report(self):
        self.inputs()
        repaired_hour = self.start + da.HOUR
        future = self.start + 4 * da.HOUR
        da.fixture(self.cache / da.filename(repaired_hour), [da.sample("future", future)])
        args = self.options(repeat=1)
        result = sc.run(args)
        self.assertEqual(result["comparison"]["changed_metric_hours"], [])
        self.assertEqual(result["repair_evidence"]["metric_hours"],
                         [{"hour": da.label(future), "opened_pr": 1}])
        html = (args.out / "report.html").read_text(encoding="utf-8")
        self.assertIn(f"{da.label(future)}: +1 (outside this report)", html)

    def test_missing_caches_fail_without_publishing(self):
        args = self.options()
        with self.assertRaisesRegex(ValueError, "--fetch"):
            sc.run(args)
        self.assertFalse(args.out.exists())

    def test_cache_conflicts_with_output_fail_before_fetch(self):
        args = self.options(fetch=True, cache=self.root / "out" / "cache")
        with patch.object(sc, "urlopen") as opener:
            with self.assertRaisesRegex(ValueError, "must not be inside"):
                sc.run(args)
            opener.assert_not_called()
        self.assertFalse(args.out.exists())

    def test_rejects_bad_benchmark_options(self):
        for args in (self.options(hours=1), self.options(hours=169),
                     self.options(repeat=0), self.options(skip=3)):
            with self.subTest(args=args), self.assertRaises(ValueError):
                sc.run(args)

    def test_download_is_cached_and_only_uses_official_url(self):
        payload = gzip.compress(json.dumps(da.sample("valid", self.start)).encode() + b"\n")
        with patch.object(sc, "urlopen", return_value=Response(payload, len(payload))) as opener:
            cached = sc.archive_path(self.cache, self.start, True)
            self.assertEqual(cached.read_bytes(), payload)
            self.assertEqual(sc.archive_path(self.cache, self.start, True), cached)
            self.assertEqual(opener.call_count, 1)
            request = opener.call_args.args[0]
            self.assertEqual(request.full_url, sc.OFFICIAL + da.filename(self.start))
            self.assertEqual(request.get_header("User-agent"), sc.USER_AGENT)
            self.assertEqual(opener.call_args.kwargs, {"timeout": 30})

    def test_truncated_or_non_gzip_download_does_not_publish(self):
        for payload, length in [(b"\x1f\x8bcut", 10), (b"not gzip", None), (b"", None)]:
            with self.subTest(payload=payload):
                with patch.object(sc, "urlopen", side_effect=lambda *a, **k: Response(payload, length)):
                    with patch.object(sc.time, "sleep"), self.assertRaises(ValueError):
                        sc.archive_path(self.cache, self.start, True)
                self.assertEqual(list(self.cache.iterdir()), [])

    def test_incomplete_gzip_with_matching_length_never_enters_cache(self):
        payload = gzip.compress(b'{"type":"PushEvent"}\n')[:-4]
        with patch.object(sc, "urlopen", return_value=Response(payload, len(payload))):
            with self.assertRaisesRegex(ValueError, "corrupt download"):
                sc.archive_path(self.cache, self.start, True)
        self.assertEqual(list(self.cache.iterdir()), [])

    def test_valid_gzip_with_invalid_records_does_not_poison_cache(self):
        valid = json.dumps(da.sample("a", self.start)).encode() + b"\n"
        duplicated = valid.replace(b'"id": "a"', b'"id": "wrong", "id": "a"')
        for raw in (b"", valid + b'{"type":"PushEvent"}\n', valid + b"not-json\n", duplicated):
            payload = gzip.compress(raw)
            with self.subTest(raw=raw), patch.object(sc, "urlopen", return_value=Response(payload)):
                with self.assertRaisesRegex(ValueError, "corrupt download"):
                    sc.archive_path(self.cache, self.start, True)
                self.assertEqual(list(self.cache.iterdir()), [])
        with patch.object(sc, "urlopen", return_value=Response(gzip.compress(valid))):
            self.assertTrue(sc.archive_path(self.cache, self.start, True).is_file())

    def test_interrupted_http_body_never_enters_cache(self):
        with patch.object(sc, "urlopen", side_effect=IncompleteRead(b"partial", 40)):
            with patch.object(sc.time, "sleep"), self.assertRaisesRegex(ValueError, "incomplete download"):
                sc.archive_path(self.cache, self.start, True)
        self.assertEqual(list(self.cache.iterdir()), [])

    def test_transient_http_error_retries_and_publishes_only_valid_bytes(self):
        payload = gzip.compress(json.dumps(da.sample("id", self.start)).encode() + b"\n")
        throttle = HTTPError("https://archive.invalid", 429, "slow down", {"Retry-After": "2"}, None)
        reset = URLError(ConnectionResetError("connection reset"))
        with patch.object(sc, "urlopen", side_effect=[throttle, reset, Response(payload)]) as opened:
            with patch.object(sc.time, "sleep") as waited:
                cached = sc.archive_path(self.cache, self.start, True)
        self.assertEqual(opened.call_count, 3)
        self.assertEqual([call.args[0] for call in waited.call_args_list], [2, 0.5])
        self.assertEqual(cached.read_bytes(), payload)
        self.assertEqual(list(self.cache.iterdir()), [cached])

    def test_partial_http_reply_cannot_be_cached_even_if_gzip_is_valid(self):
        payload = gzip.compress(json.dumps(da.sample("id", self.start)).encode() + b"\n")
        for status, range_header in ((206, True), (200, True), (206, False)):
            with self.subTest(status=status, range_header=range_header):
                reply = Response(payload, len(payload), status=status)
                if range_header:
                    reply.headers["Content-Range"] = f"bytes 0-{len(payload)-1}/{len(payload)*2}"
                with patch.object(sc, "urlopen", return_value=reply) as opened:
                    with self.assertRaisesRegex(ValueError, "complete HTTP 200 archive"):
                        sc.archive_path(self.cache, self.start, True)
                opened.assert_called_once()
                self.assertEqual(list(self.cache.iterdir()), [])

    def test_mid_body_disconnect_restarts_from_the_beginning(self):
        payload = gzip.compress(json.dumps(da.sample("id", self.start)).encode() + b"\n")

        class Truncated(Response):
            def read(self, size):
                if self.tell():
                    raise IncompleteRead(b"", 100)
                return super().read(12)

        with patch.object(sc, "urlopen", side_effect=[Truncated(payload), Response(payload)]) as opened:
            with patch.object(sc.time, "sleep"):
                cached = sc.archive_path(self.cache, self.start, True)
        self.assertEqual(opened.call_count, 2)
        self.assertEqual(cached.read_bytes(), payload)

    def test_no_retry_for_missing_source_or_long_server_delay(self):
        for code, headers in ((404, {}), (503, {"Retry-After": "30"}),
                              (429, {"Retry-After": "Wed, 09 Dec 2026 12:00:00 GMT"})):
            with self.subTest(code=code, headers=headers):
                error = HTTPError("https://archive.invalid", code, "unavailable", headers, None)
                with patch.object(sc, "urlopen", side_effect=error) as opened:
                    with patch.object(sc.time, "sleep") as waited, self.assertRaises(HTTPError):
                        sc.archive_path(self.cache, self.start, True)
                opened.assert_called_once()
                waited.assert_not_called()
                self.assertEqual(list(self.cache.iterdir()), [])

    def test_retry_attempts_are_bounded(self):
        error = TimeoutError("read timed out")
        with patch.object(sc, "urlopen", side_effect=error) as opened:
            with patch.object(sc.time, "sleep") as waited, self.assertRaises(TimeoutError):
                sc.archive_path(self.cache, self.start, True)
        self.assertEqual(opened.call_count, 3)
        self.assertEqual(waited.call_count, 2)
        self.assertEqual(list(self.cache.iterdir()), [])

    def test_download_size_limits_before_and_during_streaming(self):
        for length in (32, None, "malformed"):
            with self.subTest(length=length), patch.object(da, "MAX_COMPRESSED", 16):
                with patch.object(sc, "urlopen", return_value=Response(b"1" * 32, length)):
                    with self.assertRaisesRegex(ValueError, "archive too large|invalid download length"):
                        sc.archive_path(self.cache, self.start, True)
                self.assertEqual(list(self.cache.iterdir()), [])

    def test_independent_scan_preserves_four_digit_years(self):
        start = da.hour("0001-01-01T00:00Z")
        path = self.cache / da.filename(start)
        da.fixture(path, [da.sample("id", start)])
        self.assertEqual(sc.verify_raw([path], start, start + da.HOUR),
                         (1, {"0001-01-01T00:00Z": 1}))

    def test_disk_backed_independent_scan_preserves_distinct_ids_across_batches(self):
        later = self.start + da.HOUR
        left = self.cache / da.filename(self.start)
        right = self.cache / da.filename(later)
        def events(start, stop, stamp):
            for i in range(start, stop):
                yield da.sample(f"id-{i}", stamp)
        da.fixture(left, events(0, 5000, self.start))
        da.fixture(right, (x for group in (events(2000, 5000, self.start),
                                           events(5000, 8000, later)) for x in group))
        records, by_hour = sc.verify_raw([left, right], self.start, later + da.HOUR)
        self.assertEqual(records, 11000)
        self.assertEqual(by_hour, {da.label(self.start): 5000, da.label(later): 3000})

    def test_verification_guards_refuse_to_publish_invalid_results(self):
        self.inputs()
        original = sc.measured
        for failure, message in (
            ("rebuild", "differs from the full rebuild"),
            ("snapshot", "modified the historical snapshot"),
            ("scanner", "independent archive scan disagrees"),
        ):
            args = self.options(out=self.root / failure, repeat=1)
            def altered(root, name, database, hours, paths, start, end):
                result = original(root, name, database, hours, paths, start, end)
                if failure == "rebuild" and name == "rebuild":
                    result["report"]["value"] += 1
                if failure == "snapshot" and name == "repair":
                    with duckdb.connect(str(database)) as db:
                        db.execute("UPDATE snapshots SET report = '{}' WHERE name = 'before'")
                return result
            with self.subTest(failure=failure), patch.object(sc, "measured", side_effect=altered):
                if failure == "scanner":
                    with patch.object(sc, "verify_raw", return_value=(3, {})):
                        with self.assertRaisesRegex(ValueError, message):
                            sc.run(args)
                else:
                    with self.assertRaisesRegex(ValueError, message):
                        sc.run(args)
                self.assertFalse(args.out.exists())

    def test_partial_publish_failure_leaves_no_apparent_report(self):
        destination = self.root / "report"
        def partial_copy(_source, target, **_kwargs):
            (target / "report.html").write_text("unfinished", encoding="utf-8")
            raise OSError("simulated write failure")
        with patch.object(sc.shutil, "copytree", side_effect=partial_copy):
            with self.assertRaisesRegex(OSError, "simulated"):
                sc.publish(self.cache, destination)
        self.assertFalse(destination.exists())
        self.assertEqual(list(self.root.iterdir()), [self.cache])

    def test_workspace_cleanup_failure_does_not_publish_success(self):
        self.inputs()
        args = self.options(repeat=1)
        real_directory = tempfile.TemporaryDirectory

        @contextmanager
        def fail_after_cleanup():
            with real_directory() as work:
                yield work
            raise OSError("failed to clean work directory")

        def directory(*args, **kwargs):
            if kwargs.get("prefix") == "dataautopsy-check-":
                return real_directory(*args, **kwargs)
            return fail_after_cleanup()

        with patch.object(sc.tempfile, "TemporaryDirectory", side_effect=directory):
            with self.assertRaisesRegex(OSError, "failed to clean work directory"):
                sc.run(args)
        self.assertFalse(args.out.exists())
        self.assertEqual(list(self.root.iterdir()), [self.cache])
        self.assertTrue(sc.run(args)["after"]["complete_expected_inputs"])

    def test_independent_scan_checks_buckets_including_timezone_conversion(self):
        next_hour = self.start + da.HOUR
        repeat = da.sample("a", self.start) | {"created_at": "2025-01-01T00:15:00+01:00"}
        first = self.cache / da.filename(self.start)
        second = self.cache / da.filename(next_hour)
        da.fixture(first, [repeat, da.sample("b", next_hour), da.sample("closed", next_hour, "closed")])
        da.fixture(second, [repeat, da.sample("c", next_hour)])
        total, by_hour = sc.verify_raw([first, second], self.start, next_hour + da.HOUR)
        self.assertEqual(total, 5)
        self.assertEqual(by_hour, {da.label(self.start): 1, da.label(next_hour): 2})

    def test_independent_scan_rejects_replaced_archive_with_identical_counts(self):
        path = self.cache / da.filename(self.start)
        da.fixture(path, [da.sample("id", self.start, repo="first/project")])
        hashes = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()}
        end = self.start + da.HOUR
        self.assertEqual(sc.verify_raw([path], self.start, end, expected_digests=hashes)[0], 1)
        da.fixture(path, [da.sample("id", self.start, repo="other/project")])
        with self.assertRaisesRegex(ValueError, "source bytes changed"):
            sc.verify_raw([path], self.start, end, expected_digests=hashes)

    def test_cache_publication_never_replaces_file_that_won_the_race(self):
        first = self.root / "first.gz"
        second = self.root / "second.gz"
        target = self.cache / "source.gz"
        first.write_bytes(b"first downloader")
        second.write_bytes(b"second downloader")
        sc.publish_archive(first, target)
        sc.publish_archive(second, target)
        self.assertEqual(target.read_bytes(), b"first downloader")

    def test_concurrent_report_publication_keeps_exactly_one_complete_report(self):
        destination = self.root / "report"
        left, right = self.root / "left", self.root / "right"
        for folder in (left, right):
            folder.mkdir()
            for name in ("report.html", "report.json", "hourly.parquet"):
                (folder / name).write_text(folder.name, encoding="utf-8")

        def attempt(folder):
            try:
                sc.publish(folder, destination)
                return folder.name
            except (OSError, ValueError):
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            winners = [name for name in pool.map(attempt, (left, right)) if name]
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(list(destination.iterdir())), 3)
        self.assertEqual({f.read_text(encoding="utf-8") for f in destination.iterdir()}, set(winners))

    def test_abrupt_exit_before_and_after_atomic_report_publication(self):
        code = ("import sys,time,showcase as s; from pathlib import Path\n"
                "before = sys.argv[1] == 'before'; out=Path(sys.argv[2]); mark=Path(sys.argv[3])\n"
                "with s.stage_output(out) as staged:\n"
                "    for filename in ('report.html','report.json','hourly.parquet'):\n"
                "        (staged / filename).write_text(filename, encoding='ascii')\n"
                "    if before: mark.touch(); time.sleep(45)\n"
                "if not before: mark.touch(); time.sleep(45)\n")
        for stage in ("before", "after"):
            out = self.root / stage
            marker = self.root / f"{stage}.ready"
            child = subprocess.Popen([sys.executable, "-B", "-c", code, stage, str(out), str(marker)],
                                     cwd=Path(sc.__file__).parent, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.PIPE)
            try:
                until = time.monotonic() + 10
                while not marker.exists() and child.poll() is None and time.monotonic() < until:
                    time.sleep(0.01)
                self.assertTrue(marker.exists(), f"did not reach {stage} publication barrier")
            finally:
                child.kill()
                child.communicate(timeout=10)
            if stage == "before":
                self.assertFalse(out.exists())
            else:
                files = {"report.html", "report.json", "hourly.parquet"}
                self.assertEqual({p.name for p in out.iterdir()}, files)
                for f in files:
                    self.assertEqual((out / f).read_text(encoding="ascii"), f)

    def test_cross_platform_missing_memory_data_is_not_fabricated(self):
        stats = sc.summarize([{"elapsed_seconds": 1.0, "peak_rss_bytes": None},
                              {"elapsed_seconds": 2.0, "peak_rss_bytes": None}])
        self.assertEqual(stats["median_seconds"], 1.5)
        self.assertIsNone(stats["median_peak_rss_bytes"])


if __name__ == "__main__":
    unittest.main()
