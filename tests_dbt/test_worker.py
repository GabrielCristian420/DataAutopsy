"""Fast checks for process lifetime and typed bulk inserts."""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import duckdb

from dataautopsy_dbt import dbt, runner
from dataautopsy_dbt.contract import Case, Column


class WorkerTests(unittest.TestCase):
    def test_worker_times_out_and_is_reaped(self):
        with tempfile.TemporaryDirectory() as tmp, dbt.Worker() as worker:
            env = dict(os.environ, HOME=tmp, TEMP=tmp)
            popen = subprocess.Popen

            def slow(command, **kwargs):
                if command[0] != sys.executable:
                    return popen(command, **kwargs)
                return popen([command[0], "-c", "import time; time.sleep(60)"], **kwargs)

            with (
                patch.object(dbt.subprocess, "Popen", side_effect=slow),
                self.assertRaises(dbt.DbtError) as error,
            ):
                worker.invoke(Path(tmp), env, ["run"], 1)
            self.assertEqual(error.exception.reason, "timeout")
            self.assertIsNone(worker.process)

    def test_column_binding_handles_nulls_unicode_and_integer_limits(self):
        cols = tuple(
            Column(k, t)
            for k, t in zip(("i", "b", "s", "flag"), ("INTEGER", "BIGINT", "VARCHAR", "BOOLEAN"))
        )
        case = Case("typed", "fixture", "sales", cols, (), ())
        rows = [(-(2**31), -(2**63), "🌳", True), (2**31 - 1, 2**63 - 1, "a'b", False)]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            runner._append(root, case, rows, first=True)
            runner._append(root, case, [(None,) * 4], first=False)
            with duckdb.connect(str(root / "lab.duckdb"), read_only=True) as db:
                self.assertEqual(
                    db.execute("select * from sales order by i nulls last").fetchall(),
                    rows + [(None,) * 4],
                )
