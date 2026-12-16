from datetime import timedelta
import gzip
import json
import os
import random
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import autopsy as da


class WarehouseTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.db = da.connect(self.root / "test.duckdb")
        self.addCleanup(self.db.close)
        self.start = da.hour("2024-12-31T23:00Z")
        self.next = self.start + da.HOUR
        self.last = self.next + da.HOUR

    def load(self, when, records):
        path = self.root / da.filename(when)
        da.fixture(path, records)
        return path, da.ingest(self.db, when, path)

    def test_late_file_updates_only_its_hour_and_freezes_history(self):
        a = da.sample("first", self.start)
        self.load(self.start, [a])
        self.load(self.last, [da.sample("last", self.last)])
        end = self.last + da.HOUR
        before = da.snapshot(self.db, "before", self.start, end)
        path, result = self.load(self.next, [da.sample("late", self.next), a])
        after = da.snapshot(self.db, "after", self.start, end)
        diff = da.compare(before, after)
        self.assertEqual(diff["delta"], 1)
        self.assertEqual(diff["recovered_source_hours"], [da.label(self.next)])
        self.assertEqual(result["rebuilt_hours"], [da.label(self.next)])
        self.assertEqual(result["duplicates"], 1)
        self.assertEqual(da.ingest(self.db, self.next, path)["status"], "already_loaded")
        self.assertEqual(da.saved(self.db, "before"), before)
        self.assertEqual(da.report(self.db, self.start, end), after)

    def test_source_lineage_credits_first_archive_and_counts_duplicates(self):
        duplicate = da.sample("seen", self.start)
        self.load(self.start, [duplicate])
        new = da.sample("late", self.start)
        other = da.sample("future", self.last)
        closed = da.sample("closed", self.next, action="closed")
        path, receipt = self.load(self.next, [other, duplicate, new, new, closed])
        self.assertEqual(da.explain_source(self.db, self.next), {
            "source_hour": da.label(self.next), "archive": path.name, "sha256": receipt["sha256"],
            "records": 5, "selected": 4, "inserted": 2, "duplicates": 2,
            "metric_hours": [{"hour": da.label(self.start), "opened_pr": 1},
                             {"hour": da.label(self.last), "opened_pr": 1}],
        })
        self.assertEqual(da.explain_source(self.db, self.start)["inserted"], 1)
        self.load(self.last, [closed])
        quiet = da.explain_source(self.db, self.last)
        self.assertEqual((quiet["records"], quiet["selected"], quiet["inserted"], quiet["duplicates"]),
                         (1, 0, 0, 0))
        self.assertEqual(quiet["metric_hours"], [])

    def test_source_hour_and_event_hour_are_independent(self):
        self.load(self.next, [da.sample("late", self.start)])
        current = da.report(self.db, self.start, self.last)
        self.assertEqual(current["missing_source_hours"], [da.label(self.start)])
        self.assertEqual([x["opened_pr"] for x in current["hours"]], [1, 0])
        self.assertFalse(current["complete_expected_inputs"])

    def test_zero_pr_input_is_complete_not_missing(self):
        self.load(self.start, [da.sample("closed", self.start, action="closed"),
                               da.sample("push", self.start) | {"type": "PushEvent"}])
        current = da.report(self.db, self.start, self.next)
        self.assertTrue(current["complete_expected_inputs"])
        self.assertEqual(current["value"], 0)

    def test_deduplicates_within_batch_and_between_batches(self):
        event = da.sample("1", self.start)
        with patch.object(da, "BATCH", 1):
            _, result = self.load(self.start, [event, event, event])
        self.assertEqual(result["duplicates"], 2)
        self.assertEqual(da.report(self.db, self.start, self.next)["value"], 1)

    def test_conflicting_duplicates_in_one_hour_roll_back(self):
        with self.assertRaisesRegex(ValueError, "conflicting data"):
            self.load(self.start, [da.sample("1", self.start), da.sample("1", self.next)])
        self.assertEqual(da.report(self.db, self.start, self.next)["missing_source_hours"], [da.label(self.start)])
        self.assertEqual(self.load(self.start, [da.sample("1", self.start)])[1]["inserted"], 1)

    def test_conflict_with_saved_event_rolls_back_whole_batch(self):
        self.load(self.start, [da.sample("same", self.start)])
        with self.assertRaisesRegex(ValueError, "conflicting data"):
            self.load(self.next, [da.sample("new", self.next), da.sample("same", self.next)])
        current = da.report(self.db, self.start, self.last)
        self.assertEqual(current["value"], 1)
        self.assertEqual(current["missing_source_hours"], [da.label(self.next)])

    def test_later_source_cannot_replace_same_hour(self):
        self.load(self.start, [da.sample("1", self.start)])
        with self.assertRaisesRegex(ValueError, "different bytes"):
            self.load(self.start, [da.sample("2", self.start)])
        self.assertEqual(da.report(self.db, self.start, self.next)["value"], 1)

    def test_truncated_archive_does_not_count_as_present(self):
        path = self.root / da.filename(self.start)
        da.fixture(path, [da.sample("1", self.start)])
        path.write_bytes(path.read_bytes()[:-4])
        with self.assertRaisesRegex(ValueError, "Compressed file ended"):
            da.ingest(self.db, self.start, path)
        self.assertFalse(da.report(self.db, self.start, self.next)["complete_expected_inputs"])

    def test_invalid_last_record_rolls_back_preceding_batches(self):
        path = self.root / da.filename(self.start)
        with gzip.open(path, "wt", encoding="utf-8") as file:
            file.write(json.dumps(da.sample("1", self.start)) + "\n{bad")
        with patch.object(da, "BATCH", 1), self.assertRaisesRegex(ValueError, "line 2"):
            da.ingest(self.db, self.start, path)
        self.assertEqual(da.report(self.db, self.start, self.next)["value"], 0)
        self.assertEqual(self.load(self.start, [da.sample("1", self.start)])[1]["inserted"], 1)

    def test_timezone_normalizes_before_aggregation(self):
        row = da.sample("1", self.start) | {"created_at": "2025-01-01T00:15:00+01:00"}
        self.load(self.start, [row])
        self.assertEqual(da.report(self.db, self.start, self.next)["value"], 1)

    def test_snapshot_window_and_name_validation(self):
        before = da.snapshot(self.db, "valid", self.start, self.next)
        with self.assertRaisesRegex(ValueError, "exists"):
            da.snapshot(self.db, "valid", self.start, self.next)
        with self.assertRaisesRegex(ValueError, "same metric"):
            da.compare(before, da.report(self.db, self.start, self.last))
        with self.assertRaisesRegex(ValueError, "report must span"):
            da.report(self.db, self.start, self.start + timedelta(days=32))

    def test_demo_cli(self):
        run = subprocess.run([sys.executable, "-B", str(Path(da.__file__)), "demo"],
                             capture_output=True, text=True, check=True)
        result = json.loads(run.stdout)
        self.assertEqual(result["comparison"]["delta"], 1)
        self.assertEqual(result["repeated_input"], "already_loaded")
        self.assertTrue(result["old_snapshot_unchanged"])

    def test_dummy_non_pr_json_cannot_mark_input_complete(self):
        with self.assertRaisesRegex(ValueError, "line 1"):
            self.load(self.start, [{"type": "PushEvent"}])
        self.assertFalse(da.report(self.db, self.start, self.next)["complete_expected_inputs"])

    def test_readonly_command_does_not_create_database_on_typo(self):
        path = self.root / "nonexistent.duckdb"
        run = subprocess.run([sys.executable, "-B", str(Path(da.__file__)), "--db", str(path),
                              "report", da.label(self.start), da.label(self.next)],
                             text=True, capture_output=True)
        self.assertEqual(run.returncode, 2, run.stdout)
        self.assertFalse(path.exists())

    def test_datetime_offset_overflow_is_a_clean_input_error(self):
        row = da.sample("bad", self.start) | {"created_at": "0001-01-01T00:00:00+01:00"}
        with self.assertRaisesRegex(ValueError, "line 1"):
            self.load(self.start, [row])
        self.assertFalse(da.report(self.db, self.start, self.next)["complete_expected_inputs"])

    def test_expanded_input_is_bounded_even_when_compressed_input_is_small(self):
        with patch.object(da, "MAX_EXPANDED", 128):
            with self.assertRaisesRegex(ValueError, "expanded archive"):
                self.load(self.start, [da.sample("first", self.start), da.sample("second", self.start)])
        self.assertFalse(da.report(self.db, self.start, self.next)["complete_expected_inputs"])

    def test_randomized_archive_order_and_duplicate_events_preserve_hourly_totals(self):
        for seed in range(5):
            generator = random.Random(seed)
            hours = [self.start + n * da.HOUR for n in range(6)]
            expected = {da.label(h): 0 for h in hours}
            sources = [[] for _ in hours]
            for n in range(40):
                bucket = generator.randrange(6)
                expected[da.label(hours[bucket])] += 1
                event = da.sample(str(n), hours[bucket])
                for source in generator.sample(range(6), generator.randrange(1, 4)):
                    sources[source].append(event)
            order = list(range(6))
            generator.shuffle(order)
            with da.connect(":memory:") as db:
                for i in order:
                    path = self.root / da.filename(hours[i])
                    da.fixture(path, sources[i])
                    da.ingest(db, hours[i], path)
                result = da.report(db, self.start, hours[-1] + da.HOUR)
                self.assertEqual({row["hour"]: row["opened_pr"] for row in result["hours"]}, expected)
                self.assertTrue(result["complete_expected_inputs"])

    def test_ctrl_c_rolls_back_ingest_and_connection_can_be_reused(self):
        path = self.root / da.filename(self.start)
        da.fixture(path, [da.sample("id", self.start)])
        with patch.object(da, "stage_archive", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                da.ingest(self.db, self.start, path)
        self.assertFalse(da.report(self.db, self.start, self.next)["complete_expected_inputs"])
        self.assertEqual(da.ingest(self.db, self.start, path)["inserted"], 1)

    def test_ctrl_c_rolls_back_snapshot(self):
        with patch.object(da, "report", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                da.snapshot(self.db, "first", self.start, self.next)
        self.assertEqual(da.snapshot(self.db, "first", self.start, self.next)["value"], 0)

    def test_invalid_unicode_is_reported_with_record_number(self):
        for row in (da.sample("bad\ud800", self.start), da.sample("id", self.start, repo="bad\ud800")):
            with self.subTest(row=row), self.assertRaisesRegex(ValueError, "line 2"):
                self.load(self.start, [da.sample("valid", self.start), row])
            self.assertEqual(da.report(self.db, self.start, self.next)["value"], 0)
        self.assertEqual(self.load(self.start, [da.sample("valid", self.start)])[1]["inserted"], 1)

    def test_staged_batch_is_bounded_by_bytes(self):
        path = self.root / da.filename(self.start)
        rows = [da.sample(str(i), self.start, repo="x" * 160) for i in range(3)]
        da.fixture(path, rows)
        counts = []
        class Observe:
            def execute(_, sql, *args):
                if "INSERT INTO staged_events" in sql:
                    counts.append(len(args[0][0]))
                return self.db.execute(sql, *args)
        with patch.object(da, "MAX_LINE", 380):
            self.assertEqual(da.ingest(Observe(), self.start, path)["inserted"], 3)
        self.assertEqual(counts, [1, 1, 1])

    def test_receipt_write_failure_rolls_back_permanent_event_and_aggregate(self):
        path = self.root / da.filename(self.start)
        da.fixture(path, [da.sample("id", self.start)])
        class FailReceipt:
            def execute(_, sql, *args):
                if sql.startswith("INSERT INTO archive_hours"):
                    raise OSError("simulated disk failure")
                return self.db.execute(sql, *args)
        with self.assertRaisesRegex(OSError, "simulated disk failure"):
            da.ingest(FailReceipt(), self.start, path)
        for table in ("pr_events", "hourly_pr", "archive_hours"):
            self.assertEqual(self.db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0)
        self.assertEqual(da.ingest(self.db, self.start, path)["inserted"], 1)

    def test_cli_ingest_snapshot_show_diff_and_failures(self):
        path = self.root / da.filename(self.start)
        end = da.label(self.next)
        stamp = da.label(self.start)
        da.fixture(path, [da.sample("id", self.start)])

        def cli(*args, expected=0):
            command = [sys.executable, "-B", str(Path(da.__file__)), "--db",
                       str(self.root / "CLI warehouse.duckdb"), *args]
            run = subprocess.run(command, cwd=self.root, text=True, capture_output=True, timeout=30)
            self.assertEqual(run.returncode, expected, run.stderr)
            if expected:
                self.assertNotIn("Traceback", run.stderr)
                return run.stderr
            return json.loads(run.stdout)

        self.assertIn("expected source file", cli("ingest", stamp, "typo.gz", expected=2))
        before = cli("snapshot", "before", stamp, end)
        self.assertEqual(before["missing_source_hours"], [stamp])
        db_path = self.root / "CLI warehouse.duckdb"
        original = db_path.read_bytes()
        self.assertIn("source archive not loaded", cli("explain-source", stamp, expected=2))
        self.assertEqual(db_path.read_bytes(), original)
        self.assertEqual(cli("ingest", stamp, str(path))["inserted"], 1)
        original = db_path.read_bytes()
        evidence = cli("explain-source", stamp)
        self.assertEqual(evidence["metric_hours"], [{"hour": stamp, "opened_pr": 1}])
        self.assertEqual(db_path.read_bytes(), original)
        self.assertFalse(db_path.with_suffix(".duckdb.wal").exists())
        self.assertEqual(cli("report", stamp, end)["value"], 1)
        self.assertEqual(cli("snapshot", "after", stamp, end)["value"], 1)
        self.assertEqual(cli("show", "before"), before)
        self.assertEqual(cli("diff", "before", "after")["delta"], 1)
        self.assertEqual(cli("diff", "after", "before")["new_missing_source_hours"], [stamp])
        self.assertIn("already exists", cli("snapshot", "before", stamp, end, expected=2))
        self.assertIn("snapshot not found", cli("show", "typo", expected=2))

    def test_report_hour_limit_and_utc_syntax(self):
        self.assertEqual(len(da.report(self.db, self.start,
                                       self.start + 744 * da.HOUR)["hours"]), 744)
        for size in (0, -1, 745):
            with self.subTest(size=size), self.assertRaisesRegex(ValueError, "1 to 744"):
                da.report(self.db, self.start, self.start + size * da.HOUR)
        for stamp in ("2024-12-31T12:01Z", "2024-12-31T12:00+00:00", "2025-02-29T12:00Z"):
            with self.subTest(stamp=stamp), self.assertRaises(ValueError):
                da.hour(stamp)

    def test_exact_record_limit_and_concatenated_gzip_members(self):
        path = self.root / da.filename(self.start)
        line = (json.dumps(da.sample("id", self.start)) + "\n").encode()
        extra = (json.dumps(da.sample("id", self.start)) + "\n").encode()
        path.write_bytes(gzip.compress(line) + gzip.compress(extra))
        with patch.object(da, "MAX_LINE", len(line) - 1):
            with self.assertRaisesRegex(ValueError, "line 1: event exceeds"):
                da.ingest(self.db, self.start, path)
        with patch.object(da, "MAX_LINE", len(line)):
            result = da.ingest(self.db, self.start, path)
            self.assertEqual((result["records"], result["inserted"], result["duplicates"]), (2, 1, 1))

    def test_rejects_malformed_event_fields_and_allows_next_ingest(self):
        for row in (None, {}, {"type": "PushEvent", "id": "", "created_at": da.label(self.start)},
                    da.sample("id", self.start) | {"created_at": None},
                    da.sample("id", self.start) | {"created_at": "2024-12-31T23:00:00"},
                    da.sample("id", self.start) | {"payload": {"action": True}},
                    da.sample("id", self.start) | {"payload": {"action": " "}},
                    da.sample("id", self.start) | {"type": " "},
                    da.sample("id", self.start) | {"repo": {"name": " "}}):
            with self.subTest(row=row), self.assertRaisesRegex(ValueError, "line 1"):
                self.load(self.start, [row])
            self.assertFalse(da.report(self.db, self.start, self.next)["complete_expected_inputs"])
        valid_push = da.sample("non-PR", self.start) | {"type": "PushEvent"}
        self.assertEqual(self.load(self.start, [valid_push])[1]["inserted"], 0)

    def test_compressed_limit_and_successful_retry(self):
        path = self.root / da.filename(self.start)
        da.fixture(path, [da.sample("id", self.start)])
        size = path.stat().st_size
        with patch.object(da, "MAX_COMPRESSED", size - 1):
            with self.assertRaisesRegex(ValueError, "compressed archive exceeds"):
                da.ingest(self.db, self.start, path)
        with patch.object(da, "MAX_COMPRESSED", size):
            self.assertEqual(da.ingest(self.db, self.start, path)["inserted"], 1)

    @unittest.skipUnless(hasattr(os, "mkfifo"), "named pipes unavailable")
    def test_archive_path_must_not_be_a_named_pipe(self):
        path = self.root / da.filename(self.start)
        os.mkfifo(path)
        # A regression times out here instead of hanging the test suite.
        result = subprocess.run([sys.executable, "-B", str(Path(da.__file__)), "--db",
                                 str(self.root / "special.duckdb"), "ingest",
                                 da.label(self.start), str(path)],
                                capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("expected a regular archive file", result.stderr)

    @unittest.skipUnless(hasattr(os, "mkfifo"), "named pipes unavailable")
    def test_archive_replaced_by_pipe_between_check_and_open_is_rejected(self):
        path = self.root / da.filename(self.start)
        da.fixture(path, [da.sample("id", self.start)])
        code = ("import autopsy as a; from pathlib import Path; import os,sys\n"
                "def is_file(path):\n path.unlink(); os.mkfifo(path); return True\n"
                "Path.is_file = is_file\n"
                "a.main()")
        result = subprocess.run([sys.executable, "-B", "-c", code, "--db",
                                 str(self.root / "swapped.duckdb"), "ingest",
                                 da.label(self.start), str(path)],
                                cwd=Path(da.__file__).parent, capture_output=True,
                                text=True, timeout=5)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("expected a regular archive file", result.stderr)

    @unittest.skipUnless(sys.platform.startswith("linux"), "uses Linux file-size limits")
    def test_os_write_rejection_leaves_snapshot_and_retry_intact(self):
        rng = random.Random(67)
        path = self.root / da.filename(self.start)
        da.fixture(path, [da.sample(str(i), self.start, repo=rng.randbytes(400).hex()) for i in range(1200)])
        db = self.root / "limited.duckdb"
        with da.connect(db) as connection:
            before = da.snapshot(connection, "before", self.start, self.next)
        code = ("import sys,resource,signal,autopsy\n"
                "signal.signal(signal.SIGXFSZ,signal.SIG_IGN)\n"
                "resource.setrlimit(resource.RLIMIT_FSIZE,(32768,32768))\n"
                "autopsy.main()")
        env = os.environ | {"TMPDIR": str(self.root)}
        # The file-size limit applies to coverage's own SQLite files as well.
        env.pop("COVERAGE_PROCESS_START", None)
        result = subprocess.run([sys.executable, "-B", "-c", code, "--db", str(db),
                                 "ingest", da.label(self.start), str(path)],
                                cwd=Path(da.__file__).parent, env=env,
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("File too large", result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        with da.connect(db) as connection:
            self.assertEqual(da.report(connection, self.start, self.next), before)
            self.assertEqual(da.saved(connection, "before"), before)
            self.assertEqual(da.ingest(connection, self.start, path)["inserted"], 1200)
            self.assertEqual(da.ingest(connection, self.start, path)["status"], "already_loaded")

    def test_readonly_cli_recovers_committed_snapshot_after_abrupt_exit(self):
        path = self.root / da.filename(self.start)
        db = self.root / "committed.duckdb"
        da.fixture(path, [da.sample("id", self.start)])
        code = ("import os,sys,autopsy as a; from pathlib import Path\n"
                "db=a.connect(sys.argv[1]); stamp=a.hour(sys.argv[2])\n"
                "a.ingest(db,stamp,Path(sys.argv[3]))\n"
                "a.snapshot(db,'committed',stamp,stamp+a.HOUR); os._exit(73)")
        tool = Path(da.__file__)
        writer = subprocess.run([sys.executable, "-B", "-c", code, str(db), da.label(self.start),
                                 str(path)], cwd=tool.parent, capture_output=True, timeout=30)
        self.assertEqual(writer.returncode, 73, writer.stderr)
        self.assertTrue(db.with_suffix(".duckdb.wal").is_file())
        reader = subprocess.run([sys.executable, "-B", str(tool), "--db", str(db), "show", "committed"],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(reader.returncode, 0, reader.stderr)
        self.assertEqual(json.loads(reader.stdout)["value"], 1)

    def test_strict_json_rejects_ambiguous_receipts(self):
        path = self.root / da.filename(self.start)
        line = json.dumps(da.sample("id", self.start))
        for bad, message in (
            (line.replace('"id": "id"', '"id": "old", "id": "id"'), "duplicate JSON field"),
            (line.replace('"action": "opened"', '"action": "opened", "action": "closed"'), "duplicate JSON field"),
            (line[:-1] + ', "unrelated": NaN}', "invalid JSON number"),
        ):
            with self.subTest(bad=bad):
                path.write_bytes(gzip.compress((line + "\n" + bad + "\n").encode()))
                with self.assertRaisesRegex(ValueError, "line 2: " + message):
                    da.ingest(self.db, self.start, path)
                self.assertEqual(self.db.execute("SELECT COUNT(*) FROM archive_hours").fetchone()[0], 0)
                self.assertEqual(da.report(self.db, self.start, self.next)["value"], 0)

    def test_rejects_archive_rewritten_in_place_after_read_begins(self):
        import io
        path = self.root / da.filename(self.start)
        original = b"a" * (1024 * 1024) + b"original"
        path.write_bytes(original)

        class RewriteOnWrite(io.BytesIO):
            def write(self, data):
                if not self.tell():
                    with path.open("r+b") as changer:
                        changer.seek(-len(b"replaced"), os.SEEK_END)
                        changer.write(b"replaced")
                    attrs = path.stat()
                    # Force a discernible mtime change even on coarse filesystems.
                    os.utime(path, ns=(attrs.st_atime_ns, attrs.st_mtime_ns + 2_000_000_000))
                return super().write(data)

        with self.assertRaisesRegex(ValueError, "source archive changed while reading"):
            da.archive_copy(path, RewriteOnWrite())
        self.assertEqual(len(path.read_bytes()), len(original))

    def test_cli_interrupted_ingest_returns_130_and_can_be_retried(self):
        path = self.root / da.filename(self.start)
        db = self.root / "interrupted-cli.duckdb"
        da.fixture(path, [da.sample("id", self.start)])
        code = ("import autopsy as a\n"
                "def interrupted(*args): raise KeyboardInterrupt\n"
                "a.stage_archive = interrupted; a.main()")
        args = ["--db", str(db), "ingest", da.label(self.start), str(path)]
        result = subprocess.run([sys.executable, "-B", "-c", code, *args], cwd=Path(da.__file__).parent,
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 130, result.stderr)
        self.assertEqual(result.stderr.strip(), "data-autopsy: interrupted")
        with da.connect(db) as connection:
            self.assertFalse(da.report(connection, self.start, self.next)["complete_expected_inputs"])
            self.assertEqual(da.ingest(connection, self.start, path)["inserted"], 1)

    def test_cli_will_not_initialize_inside_an_unrelated_duckdb_database(self):
        import duckdb

        db = self.root / "other-project.duckdb"
        original = [("client_data", "BASE TABLE"), ("summary", "VIEW")]
        with duckdb.connect(str(db)) as foreign:
            foreign.execute("CREATE TABLE client_data (value INTEGER)")
            foreign.execute("INSERT INTO client_data VALUES (42)")
            foreign.execute("CREATE VIEW summary AS SELECT * FROM client_data")
        selected = da.label(self.start)
        end = da.label(self.next)
        path = self.root / da.filename(self.start)
        da.fixture(path, [da.sample("id", self.start)])
        for command in (["ingest", selected, str(path)], ["snapshot", "before", selected, end],
                        ["report", selected, end]):
            with self.subTest(command=command[0]):
                result = subprocess.run([sys.executable, "-B", str(Path(da.__file__)), "--db",
                                         str(db), *command], capture_output=True, text=True, timeout=15)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("is not a DataAutopsy warehouse", result.stderr)
        with duckdb.connect(str(db), read_only=True) as foreign:
            self.assertEqual(foreign.execute("SELECT * FROM summary").fetchall(), [(42,)])
            self.assertEqual(foreign.execute("""
                SELECT table_name, table_type FROM information_schema.tables ORDER BY table_name
            """).fetchall(), original)

    def test_cli_will_not_initialize_in_database_with_only_non_table_objects(self):
        import duckdb

        cases = [
            ("schema", "CREATE SCHEMA client", "duckdb_schemas()", "schema_name", "client"),
            ("sequence", "CREATE SEQUENCE client_ids", "duckdb_sequences()", "sequence_name", "client_ids"),
            ("macro", "CREATE MACRO twice(x) AS x*2", "duckdb_functions()", "function_name", "twice"),
            ("type", "CREATE TYPE priority AS ENUM ('high', 'low')", "duckdb_types()", "type_name", "priority"),
        ]
        for name, create, catalog, column, expected in cases:
            with self.subTest(object=name):
                db = self.root / f"{name}-only.duckdb"
                with duckdb.connect(str(db)) as foreign:
                    foreign.execute(create)
                original = db.read_bytes()
                result = subprocess.run([
                    sys.executable, "-B", str(Path(da.__file__)), "--db", str(db),
                    "snapshot", "before", da.label(self.start), da.label(self.next),
                ], capture_output=True, text=True, timeout=15)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("is not a DataAutopsy warehouse", result.stderr)
                self.assertEqual(db.read_bytes(), original)
                with duckdb.connect(str(db), read_only=True) as foreign:
                    self.assertEqual(foreign.execute("SHOW TABLES").fetchall(), [])
                    self.assertEqual(foreign.execute(
                        f"SELECT {column} FROM {catalog} WHERE {column} = ?", [expected]
                    ).fetchall(), [(expected,)])

    def test_names_matching_warehouse_are_not_enough_to_accept_database(self):
        import duckdb

        variants = {
            "unrelated": "DROP TABLE pr_events; CREATE TABLE pr_events (ticket TEXT); "
                         "INSERT INTO pr_events VALUES ('keep me')",
            "wrong_type": "ALTER TABLE pr_events ALTER repo SET DATA TYPE BIGINT",
            "missing_primary_key": "DROP TABLE pr_events; CREATE TABLE pr_events "
                                   "(event_id VARCHAR NOT NULL, event_time TIMESTAMP NOT NULL, "
                                   "repo VARCHAR NOT NULL, source_hour TIMESTAMP NOT NULL)",
            "wrong_nullability": "ALTER TABLE pr_events ALTER repo DROP NOT NULL",
            "wrong_default": "ALTER TABLE pr_events ALTER repo SET DEFAULT 'other'",
        }
        for name, changes in variants.items():
            with self.subTest(shape=name):
                db = self.root / f"{name}.duckdb"
                with duckdb.connect(str(db)) as foreign:
                    foreign.execute(da.SCHEMA)
                    foreign.execute(changes)
                original = db.read_bytes()
                for read_only in (True, False):
                    with self.assertRaisesRegex(ValueError, "is not a DataAutopsy warehouse"):
                        da.connect(db, read_only=read_only)
                self.assertEqual(db.read_bytes(), original)

    def test_invalid_cli_arguments_do_not_create_or_change_a_warehouse(self):
        archive = self.root / da.filename(self.start)
        da.fixture(archive, [da.sample("preflight", self.start)])
        start, end = da.label(self.start), da.label(self.next)
        cases = [
            (["ingest", "2024-12-31T23:01Z", str(archive)], "use a UTC hour"),
            (["ingest", "2024-02-30T23:00Z", str(archive)], "day is out of range"),
            (["ingest", start, "wrong.json.gz"], "expected source file named"),
            (["snapshot", "bad name", start, end], "snapshot name"),
            (["snapshot", "x" * 61, start, end], "snapshot name"),
            (["snapshot", "before", "23:00", end], "use a UTC hour"),
            (["snapshot", "before", start, start], "report must span"),
            (["snapshot", "before", end, start], "report must span"),
            (["snapshot", "before", start, "2025-02-01T00:00Z"], "report must span"),
            (["report", "23:00", end], "use a UTC hour"),
            (["explain-source", "23:00"], "use a UTC hour"),
        ]
        for index, (args, reason) in enumerate(cases):
            with self.subTest(args=args):
                path = self.root / f"preflight-{index}.duckdb"
                cli = [sys.executable, "-B", da.__file__, "--db", str(path)]
                rejected = subprocess.run(cli + args, capture_output=True, text=True, timeout=15)
                self.assertEqual(rejected.returncode, 2, rejected.stderr)
                self.assertIn(reason, rejected.stderr)
                self.assertFalse(path.exists())
                self.assertFalse(path.with_suffix(".duckdb.wal").exists())

                accepted = subprocess.run(cli + ["ingest", start, str(archive)],
                                          capture_output=True, text=True, timeout=15)
                self.assertEqual(accepted.returncode, 0, accepted.stderr)
                self.assertEqual(json.loads(accepted.stdout)["inserted"], 1)
                before = path.read_bytes()
                rejected = subprocess.run(cli + args, capture_output=True, text=True, timeout=15)
                self.assertEqual(rejected.returncode, 2, rejected.stderr)
                self.assertIn(reason, rejected.stderr)
                self.assertEqual(path.read_bytes(), before)
                self.assertFalse(path.with_suffix(".duckdb.wal").exists())

    def test_existing_warehouse_without_schema_marker_can_reopen(self):
        import duckdb

        db = self.root / "old.duckdb"
        with duckdb.connect(str(db)) as old:
            old.execute(da.SCHEMA)
        with da.connect(db, read_only=True) as reader:
            self.assertEqual(da.report(reader, self.start, self.next)["value"], 0)
        with da.connect(db) as writer:
            self.assertEqual(da.snapshot(writer, "new", self.start, self.next)["value"], 0)

    def test_cli_competing_writer_cannot_leave_partial_metric_or_receipt(self):
        import time
        path = self.root / da.filename(self.start)
        db = self.root / "busy.duckdb"
        mark = self.root / "ready"
        da.fixture(path, [da.sample("id", self.start)])
        with da.connect(db) as connection:
            before = da.snapshot(connection, "before", self.start, self.next)
        tool = Path(da.__file__)
        code = ("import sys,time,autopsy as a; from pathlib import Path\n"
                "from contextlib import contextmanager\n"
                "original = a.transaction; mark = Path(sys.argv.pop(1))\n"
                "@contextmanager\n"
                "def hold_before_commit(db):\n"
                "    with original(db):\n"
                "        yield\n"
                "        mark.touch(); time.sleep(45)\n"
                "a.transaction = hold_before_commit; a.main()\n")
        args = ["--db", str(db), "ingest", da.label(self.start), str(path)]
        holder = subprocess.Popen([sys.executable, "-B", "-c", code, str(mark), *args],
                                  cwd=tool.parent, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        try:
            until = time.monotonic() + 10
            while not mark.exists() and holder.poll() is None and time.monotonic() < until:
                time.sleep(0.01)
            self.assertTrue(mark.exists(), "writer did not reach pre-commit barrier")
            contender = subprocess.run([sys.executable, "-B", str(tool), *args],
                                       capture_output=True, text=True, timeout=10)
            self.assertEqual(contender.returncode, 2, contender.stderr)
            self.assertIsNone(holder.poll(), "competing writer exited before the contention check")
            self.assertRegex(
                contender.stderr.lower(),
                r"could not set lock|conflicting lock|being used by another process|file is already open in",
            )
            self.assertNotIn("Traceback", contender.stderr)
        finally:
            holder.kill()
            holder.communicate(timeout=10)
        with da.connect(db, read_only=True) as connection:
            self.assertEqual(da.report(connection, self.start, self.next), before)
            self.assertEqual(da.saved(connection, "before"), before)
        retry = subprocess.run([sys.executable, "-B", str(tool), *args],
                               capture_output=True, text=True, timeout=10)
        self.assertEqual(retry.returncode, 0, retry.stderr)
        self.assertEqual(json.loads(retry.stdout)["inserted"], 1)

    def test_process_exit_during_ingest_leaves_no_committed_receipt(self):
        path = self.root / da.filename(self.start)
        work = self.root / "interrupted.duckdb"
        da.fixture(path, [da.sample("id", self.start)])
        code = ("import os,sys,autopsy as a; from pathlib import Path\n"
                "original = a.stage_archive\n"
                "def abort(db, source):\n original(db,source); os._exit(73)\n"
                "a.stage_archive = abort\n"
                "a.ingest(a.connect(sys.argv[1]),a.hour(sys.argv[2]),Path(sys.argv[3]))")
        child = subprocess.run([sys.executable, "-B", "-c", code, str(work),
                                da.label(self.start), str(path)], cwd=Path(da.__file__).parent,
                               capture_output=True, timeout=30)
        self.assertEqual(child.returncode, 73, child.stderr.decode())
        with da.connect(work) as db:
            self.assertFalse(da.report(db, self.start, self.next)["complete_expected_inputs"])
            self.assertEqual(da.ingest(db, self.start, path)["inserted"], 1)


if __name__ == "__main__":
    unittest.main()
