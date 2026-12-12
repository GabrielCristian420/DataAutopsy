"""Deterministic reducer tests with simulated check outcomes, no dbt processes."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dataautopsy_dbt import report, runner
from dataautopsy_dbt.contract import load_case

ROOT = Path(__file__).resolve().parents[1]


class MinimizeTests(unittest.TestCase):
    def setUp(self):
        self.case = load_case(ROOT / "examples/dbt/cases/orders_noise.json")
        self.result = {
            "status": "mismatch",
            "reason": "row_diff",
            "model": "model",
            "configured_key": "customer_id",
            "first_divergence": "b2",
            "retry_changed": False,
        }
        self.observed = {
            "witness": (101, 7, 1),
            "checkpoint": "b2",
            "columns": (
                ("order_id", "INTEGER"),
                ("customer_id", "INTEGER"),
                ("arrival", "INTEGER"),
            ),
            "retry_missing": True,
        }

    def reduce(self, fake, attempts=12):
        with tempfile.TemporaryDirectory() as tmp, patch.object(runner, "_checkpoints", fake):
            return runner._reduce(
                Path(tmp),
                ROOT / "examples/dbt/models/by_customer.sql",
                self.case,
                self.result,
                10,
                self.observed,
                attempts,
            )

    @staticmethod
    def passing(base, model, case, result, timeout, observed, progress=None, worker=None):
        rows = [row for batch in case.batches for row in batch.rows]
        present = (101, 7, 1) in rows and (102, 7, 4) in rows
        result.update(reason="row_diff", first_divergence="b2", retry_changed=False)
        observed.update(target_missing=present, retry_missing=present)

    def test_witness_group_is_replayed_and_smaller_case_published(self):
        calls = []

        def fake(*args, **kwargs):
            calls.append(args[2])
            self.passing(*args)

        meta, case = self.reduce(fake)
        self.assertEqual(meta["status"], "verified")
        self.assertEqual(meta["attempts"], 2)
        self.assertEqual([b["rows"] for b in case["batches"]], [[[101, 7, 1]], [[102, 7, 4]]])
        self.assertEqual(calls[0], calls[1])
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "out"
            result = dict(
                self.result,
                minimization=meta,
                case_id="orders_noise",
                failed_at=None,
                checkpoints=[],
            )
            report.publish(out, result, case)
            self.assertEqual(load_case(out / "minimized-case.json"), calls[1])
            self.assertNotIn("101", (out / "result.json").read_text())

    def test_changed_witness_and_retry_are_rejected(self):
        def fake(*args, **kwargs):
            self.passing(*args)
            args[-1]["target_missing"] = False

        meta, case = self.reduce(fake, 3)
        self.assertEqual(meta["attempts"], 2)
        self.assertEqual(meta["status"], "no_verified_reduction")
        self.assertIsNone(case)

    def test_final_replay_failure_does_not_publish_candidate(self):
        calls = 0

        def fake(*args, **kwargs):
            nonlocal calls
            calls += 1
            self.passing(*args)
            if calls == 2:
                args[-1]["retry_missing"] = False

        meta, case = self.reduce(fake, 2)
        self.assertEqual(meta["status"], "no_verified_reduction")
        self.assertIsNone(case)

    def test_low_budget_and_inapplicable_case(self):
        meta, case = self.reduce(self.passing, 1)
        self.assertEqual(meta["attempts"], 0)
        self.assertIsNone(case)
        self.result["status"] = "match"
        meta, case = self.reduce(self.passing)
        self.assertEqual(meta["status"], "inapplicable")
        self.assertEqual(meta["attempts"], 0)
        self.assertIsNone(case)

    def test_oversized_serialization_is_not_published(self):
        with patch.object(runner.json, "dumps", return_value="x" * (2 * 1024 * 1024)):
            meta, case = self.reduce(self.passing, 2)
        self.assertEqual(meta["status"], "no_verified_reduction")
        self.assertIsNone(case)


if __name__ == "__main__":
    unittest.main()
