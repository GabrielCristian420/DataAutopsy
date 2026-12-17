"""Printed paths must not change the result of a command that has already written files."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
NAME = "Sibiu Ș 🚗"


class ConsolePathTests(unittest.TestCase):
    def invoke(self, *args, encoding="ascii"):
        return subprocess.run(
            [sys.executable, "-m", "dataautopsy_dbt", *map(str, args)],
            cwd=ROOT,
            env={**os.environ, "PYTHONIOENCODING": encoding},
            capture_output=True,
            timeout=30,
        )

    def test_install_status_and_path_survive_ascii_output(self):
        with tempfile.TemporaryDirectory() as temp:
            project = Path(temp) / NAME
            project.mkdir()
            proc = self.invoke("install-skill", "--project", project)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            target = project / ".agents" / "skills" / "dbt-incremental-parity"
            self.assertTrue((target / "SKILL.md").is_file())
            self.assertIn(ascii(str(target.resolve())).encode("ascii"), proc.stdout)
            self.assertEqual(proc.stderr, b"")

    def test_inconclusive_retains_exit_code_and_report_path_in_pipes(self):
        with tempfile.TemporaryDirectory() as temp:
            for encoding in ("ascii", "utf-8"):
                with self.subTest(encoding=encoding):
                    out = Path(temp) / (NAME + encoding)
                    proc = self.invoke(
                        "check",
                        "--model", ROOT / "examples/dbt/models/by_order.sql",
                        "--configured-key", "order_id",
                        "--case", out.parent / "missing.json",
                        "--out", out,
                        encoding=encoding,
                    )
                    report = out / "result.json"
                    self.assertEqual(proc.returncode, 2, proc.stderr)
                    self.assertEqual(json.loads(report.read_bytes())["exit_code"], 2)
                    display = ascii(str(report)) if encoding == "ascii" else str(report)
                    self.assertIn(display.encode(encoding), proc.stdout)
                    self.assertEqual(proc.stderr, b"")
