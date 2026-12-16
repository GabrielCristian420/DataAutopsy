from pathlib import Path
import tempfile
import unittest

import autopsy as da
import showcase as sc


class VisibilityTests(unittest.TestCase):
    def test_only_public_openings_contribute_to_repair(self):
        start = da.hour("2026-02-25T00:00Z")
        late, end = start + da.HOUR, start + 2 * da.HOUR
        with tempfile.TemporaryDirectory() as work, da.connect(":memory:") as db:
            first, second = (Path(work) / da.filename(h) for h in (start, late))
            hidden = da.sample("shared", start, repo="private/example") | {"public": False}
            visible = da.sample("shared", late) | {"public": True}
            da.fixture(first, [hidden, hidden])
            da.fixture(second, [visible, da.sample("legacy", start), hidden])
            da.ingest(db, start, first)
            before = da.snapshot(db, "before", start, end)
            self.assertEqual(before["value"], 0)
            self.assertEqual(before["missing_source_hours"], [da.label(late)])
            evidence = da.explain_source(db, start)
            self.assertEqual((evidence["records"], evidence["selected"], evidence["metric_hours"]), (2, 0, []))
            repair = da.ingest(db, late, second)
            self.assertEqual((repair["records"], repair["selected"], repair["inserted"]), (3, 2, 2))
            self.assertEqual(da.compare(before, da.report(db, start, end))["delta"], 2)
            self.assertEqual(da.saved(db, "before"), before)
            self.assertEqual(sc.verify_raw([first, second], start, end),
                             (5, {da.label(start): 1, da.label(late): 1}))

    def test_non_boolean_flag_does_not_confirm_coverage(self):
        start = da.hour("2026-02-25T00:00Z")
        with tempfile.TemporaryDirectory() as work, da.connect(":memory:") as db:
            path = Path(work) / da.filename(start)
            for flag in ["false", 0, 1, None]:
                with self.subTest(flag=flag):
                    da.fixture(path, [da.sample("ok", start), da.sample("bad", start) | {"public": flag}])
                    with self.assertRaisesRegex(ValueError, "line 2: public must be a boolean"):
                        da.ingest(db, start, path)
                    self.assertFalse(da.report(db, start, start + da.HOUR)["complete_expected_inputs"])
            da.fixture(path, [da.sample("ok", start)])
            self.assertEqual(da.ingest(db, start, path)["inserted"], 1)
