"""The README demo must leave an existing project's dbt artifacts alone."""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PROOF = Path(__file__).resolve().parents[1] / "examples/dbt/proof.py"


class ProofTests(unittest.TestCase):
    def test_isolates_dbt_output_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            target, logs = Path(tmp) / "target", Path(tmp) / "logs"
            target.mkdir()
            logs.mkdir()
            (target / "run_results.json").write_bytes(b"{}")
            (logs / "dbt.log").write_bytes(b"previous run\n")
            env = dict(os.environ, DBT_TARGET_PATH=str(target), DBT_LOG_PATH=str(logs))
            env["PATH"] = str(Path(sys.executable).parent) + os.pathsep + os.environ.get("PATH", "")
            proc = subprocess.run(
                [sys.executable, str(PROOF)],
                cwd=tmp,
                env=env,
                capture_output=True,
                text=True,
                timeout=1200,
            )
            self.assertEqual((target / "run_results.json").read_bytes(), b"{}")
            self.assertEqual((logs / "dbt.log").read_bytes(), b"previous run\n")
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn("Order 101 disappeared only with customer_id", proc.stdout)
