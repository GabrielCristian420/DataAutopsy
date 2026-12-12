"""Paired end-to-end trials, with no speed threshold on shared CI runners."""

import json
import runpy
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from time import perf_counter

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples/dbt"
VERIFY = ROOT / ".agents/skills/dbt-incremental-parity/scripts/verify.py"


class ReplayTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def replay(self, model, key, case, code, name, *options):
        out = self.root / name
        start = perf_counter()
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "dataautopsy_dbt",
                "check",
                "--model",
                str(model),
                "--configured-key",
                key,
                "--case",
                str(case),
                "--out",
                str(out),
                *options,
            ],
            capture_output=True,
            text=True,
            timeout=1500,
        )
        elapsed = perf_counter() - start
        self.assertEqual(proc.returncode, code, proc.stdout + proc.stderr)
        report = json.loads((out / "result.json").read_bytes())
        runpy.run_path(str(VERIFY))["verify"](report, model, case.read_bytes(), proc.returncode)
        return report, elapsed

    def test_same_mismatch_with_fresh_and_reused_interpreters(self):
        model = EXAMPLES / "models/by_customer.sql"
        case = EXAMPLES / "cases/orders.json"
        fresh, slow = self.replay(model, "customer_id", case, 1, "fresh", "--fresh-process")
        warm, fast = self.replay(model, "customer_id", case, 1, "shared")
        ids = set()
        for result in (fresh, warm):
            self.assertEqual(result["first_divergence"], "b2")
            self.assertFalse(result["retry_changed"])
            for point in result["checkpoints"]:
                for side in ("actual", "reference"):
                    ids.add(point.pop(side)["invocation_id"])
        self.assertEqual(len(ids), 12)
        self.assertEqual(fresh["checkpoints"], warm["checkpoints"])
        print(
            f"Two-batch parity: fresh={slow:.2f}s reused={fast:.2f}s ratio={slow / fast:.2f}x",
            flush=True,
        )

    def test_keyless_append_with_ctes(self):
        model = EXAMPLES / "models/append_orders.sql"
        case = EXAMPLES / "cases/orders.json"
        result, _ = self.replay(model, "none", case, 0, "append")
        self.assertEqual(result["strategy"], "append")
        self.assertEqual([p["actual_rows"] for p in result["checkpoints"]], [1, 2, 2])

    def test_append_can_duplicate_rows_despite_a_configured_key(self):
        model = self.root / "repeat_orders.sql"
        original = (EXAMPLES / "models/append_orders.sql").read_text()
        model.write_text(
            original.replace(
                "strategy='append'", "strategy='append', unique_key='order_id'"
            ).replace("arrival >", "arrival >=")
        )
        data = json.loads((EXAMPLES / "cases/orders.json").read_bytes())
        data["identity"] = []  # Compare duplicate counts, without imposing uniqueness.
        case = self.root / "duplicates.json"
        case.write_text(json.dumps(data))
        result, _ = self.replay(model, "order_id", case, 1, "duplicates")
        self.assertEqual(result["first_divergence"], "b2")
        self.assertTrue(result["retry_changed"])
        self.assertEqual([p["extra"] for p in result["checkpoints"]], [0, 1, 2])
