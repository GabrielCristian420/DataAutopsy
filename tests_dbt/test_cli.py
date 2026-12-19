"""Check results at the same process boundary a consumer uses."""

import hashlib
import json
import runpy
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from dataautopsy_dbt import report

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples" / "dbt"
SKILL = ROOT / ".agents" / "skills" / "dbt-incremental-parity"
verify = runpy.run_path(str(SKILL / "scripts" / "verify.py"))["verify"]
EXPECTED = json.loads(Path(__file__).with_name("expected.json").read_text(encoding="utf-8"))[
    "tests"
]


def run_case(out, model, key, case, *options):
    return subprocess.run(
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
        text=True,
        capture_output=True,
        timeout=1200,
    )


class CliTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name) / "result"
        self.model = EXAMPLES / "models/by_customer.sql"
        self.case = EXAMPLES / "cases/orders.json"

    def test_refuse_existing_output(self):
        self.out.mkdir()
        original = self.out / "result.json"
        original.write_bytes(b"untouched")
        proc = run_case(self.out, self.model, "customer_id", self.case)
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(original.read_bytes(), b"untouched")
        with self.assertRaises(FileExistsError):
            report.publish(self.out, {})

    def test_missing_model_is_inconclusive(self):
        proc = run_case(self.out, self.model.with_name("absent.sql"), "customer_id", self.case)
        self.assertEqual(proc.returncode, 2)
        result = json.loads((self.out / "result.json").read_bytes())
        self.assertEqual(result["status"], "inconclusive")
        self.assertEqual(result["checkpoints"], [])

    def test_inconclusive_is_never_reduced(self):
        proc = run_case(self.out, self.model, "order_id", self.case, "--minimize")
        self.assertEqual(proc.returncode, 2)
        self.assertIn("minimization / inapplicable", proc.stdout)
        self.assertFalse((self.out / "minimized-case.json").exists())
        self.assertEqual(
            json.loads((self.out / "result.json").read_bytes())["minimization"]["attempts"], 0
        )

    def test_bad_key_is_not_an_override(self):
        proc = run_case(self.out, self.model, "order_id", self.case)
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(
            json.loads((self.out / "result.json").read_bytes())["reason"], "unsupported"
        )

    def test_private_input_does_not_leak_on_error(self):
        broken = self.out.parent / "broken.json"
        broken.write_text('{"token": "private_sentinel"}')
        proc = run_case(self.out, self.model, "customer_id", broken)
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(
            json.loads((self.out / "result.json").read_bytes())["reason"], "invalid_case"
        )
        public = (
            proc.stdout
            + proc.stderr
            + "".join(p.read_text(encoding="utf-8") for p in self.out.iterdir())
        )
        self.assertNotIn("private_sentinel", public)


class RealModelTests(unittest.TestCase):
    def test_final_tables(self):
        self.assertEqual(len(EXPECTED), 6)
        for test in EXPECTED:
            with (
                self.subTest(model=test["model_file"], case=test["case_file"]),
                tempfile.TemporaryDirectory() as tmp,
            ):
                model, case = EXAMPLES / test["model_file"], EXAMPLES / test["case_file"]
                out = Path(tmp) / "report"
                reduce = case.name == "orders_noise.json" and model.name == "by_customer.sql"
                options = ("--minimize", "--max-attempts", "2") if reduce else ()
                proc = run_case(out, model, test["configured_key"], case, *options)
                self.assertEqual(proc.returncode, test["exit_code"], proc.stdout + proc.stderr)
                result = json.loads((out / "result.json").read_bytes())
                files = {"result.json", "summary.md"}
                if reduce:
                    self.assertIn("6 -> 2 rows", proc.stdout)
                    files.add("minimized-case.json")
                    meta = result["minimization"]
                    self.assertEqual((meta["status"], meta["attempts"]), ("verified", 2))
                    self.assertEqual((meta["original_rows"], meta["final_rows"]), (6, 2))
                    fixture = json.loads((out / "minimized-case.json").read_bytes())
                    self.assertEqual(
                        [b["rows"] for b in fixture["batches"]], [[[101, 7, 1]], [[102, 7, 4]]]
                    )
                else:
                    self.assertNotIn("minimization", result)
                self.assertEqual({p.name for p in out.iterdir()}, files)
                for field in (
                    "exit_code",
                    "status",
                    "first_divergence",
                    "retry_changed",
                    "configured_key",
                ):
                    self.assertEqual(result[field], test[field])
                self.assertEqual(
                    result["model_sha256"], hashlib.sha256(model.read_bytes()).hexdigest()
                )
                self.assertEqual(
                    result["case_sha256"], hashlib.sha256(case.read_bytes()).hexdigest()
                )
                ids = set()
                for i, (observed, expected) in enumerate(
                    zip(result["checkpoints"], test["checkpoints"], strict=True)
                ):
                    self.assertEqual({k: observed[k] for k in expected}, expected)
                    for side in ("actual", "reference"):
                        evidence = observed[side]
                        ids.add(evidence["invocation_id"])
                        self.assertTrue(
                            evidence["source_verified"] and evidence["operation_verified"]
                        )
                        self.assertEqual(evidence["node_id"], "model.parity_check." + model.stem)
                        mode = (
                            "full_refresh"
                            if side == "reference"
                            else ("seed" if i == 0 else "incremental")
                        )
                        self.assertEqual(evidence["mode"], mode)
                        self.assertEqual(evidence["source_rows"], expected["reference_rows"])
                        self.assertEqual(
                            set(evidence["artifact_sha256"]), {"manifest", "results", "log"}
                        )
                        for digest in evidence["artifact_sha256"].values():
                            self.assertRegex(digest, r"^[0-9a-f]{64}$")
                self.assertEqual(len(ids), 6)
                verify(result, model, case.read_bytes(), proc.returncode)
                for change in (
                    {"configured_key": "unrelated"},
                    {"versions": {}},
                    {"version": True},
                ):
                    with self.assertRaises((ValueError, KeyError)):
                        verify(dict(result, **change), model, case.read_bytes(), proc.returncode)
                with self.assertRaises(ValueError):
                    verify(result, model, case.read_bytes() + b" ", proc.returncode)
                with self.assertRaises(ValueError):
                    verify(result, model, case.read_bytes(), 1 - proc.returncode)
                points = result["checkpoints"]
                # Missing or partially written per-run evidence is inconclusive, not a crash.
                for side, invalid in (("actual", None), ("reference", [])):
                    with self.subTest(incomplete=side):
                        first = {**points[0], side: invalid}
                        broken = {**result, "checkpoints": [first, *points[1:]]}
                        candidate = Path(tmp) / "incomplete.json"
                        candidate.write_text(json.dumps(broken), encoding="utf-8")
                        observed = subprocess.run(
                            [
                                sys.executable, SKILL / "scripts/verify.py", candidate,
                                model, case, str(proc.returncode),
                            ],
                            capture_output=True,
                            text=True,
                            timeout=30,
                        )
                        self.assertEqual(observed.returncode, 2, observed.stdout + observed.stderr)
                        self.assertIn("Inconclusive.", observed.stdout)
                        self.assertEqual(observed.stderr, "")
                with self.assertRaises(ValueError):
                    verify(
                        dict(result, checkpoints=points[:-1]),
                        model,
                        case.read_bytes(),
                        proc.returncode,
                    )
                points[-1]["actual"]["invocation_id"] = points[0]["actual"]["invocation_id"]
                with self.assertRaises(ValueError):
                    verify(result, model, case.read_bytes(), proc.returncode)
