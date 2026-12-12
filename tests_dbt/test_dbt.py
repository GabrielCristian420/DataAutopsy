import json
import tempfile
import unittest
from pathlib import Path

import duckdb

from dataautopsy_dbt.dbt import DbtError, _operation, _validate, execute, prepare


class DbtIntegrationTests(unittest.TestCase):
    def test_real_seed_incremental_and_full_refresh(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            sql = base / "orders.sql"
            data = b"{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='id') }}\nselect id from {{ source('fixture', 'sales') }}\n"
            sql.write_bytes(data)
            root = base / "nested" / "project"
            prepare(root, sql, "fixture", "sales")
            self.assertEqual((root / "models" / "orders.sql").read_bytes(), data)
            con = duckdb.connect(str(root / "lab.duckdb"))
            con.execute("create table sales (id integer)")
            con.execute("insert into sales values (1)")
            con.close()
            seed = execute(root, "orders", "id", "fixture", "sales", "seed", 180)
            con = duckdb.connect(str(root / "lab.duckdb"))
            con.execute("insert into sales values (2)")
            con.close()
            inc = execute(root, "orders", "id", "fixture", "sales", "incremental", 180)
            ref_root = base / "reference"
            prepare(ref_root, sql, "fixture", "sales")
            con = duckdb.connect(str(ref_root / "lab.duckdb"))
            con.execute("create table sales (id integer)")
            con.execute("insert into sales values (1), (2)")
            con.close()
            ref = execute(ref_root, "orders", "id", "fixture", "sales", "full_refresh", 180)
            self.assertEqual(
                len({seed["invocation_id"], inc["invocation_id"], ref["invocation_id"]}), 3
            )
            self.assertTrue(all(x["operation_verified"] for x in (seed, inc, ref)))
            con = duckdb.connect(str(root / "lab.duckdb"), read_only=True)
            self.assertEqual(
                con.execute("select * from orders order by id").fetchall(), [(1,), (2,)]
            )
            con.close()
            # A torn/mismatched artifact cannot be accepted as evidence.
            invocation_dirs = list((root / ".invocations").iterdir())
            target = next(
                p / "target"
                for p in invocation_dirs
                if json.loads((p / "target" / "run_results.json").read_text())["metadata"][
                    "invocation_id"
                ]
                == seed["invocation_id"]
            )
            manifest = json.loads((target / "manifest.json").read_text())
            results = json.loads((target / "run_results.json").read_text())
            results["metadata"]["invocation_id"] = inc["invocation_id"]
            with self.assertRaises(DbtError) as error:
                _validate(manifest, results, "", "orders", "id", "fixture", "sales", "seed")
            self.assertEqual(error.exception.reason, "evidence_missing")

    def test_comments_are_not_execution_evidence(self):
        node = "model.parity_check.orders"
        log = (
            "01:00:00.000000 [debug] [Thread-1]: On " + node + ': /* {"app": "dbt"} */\n'
            'select \'delete from "lab"."main"."orders"\'; -- insert into\nSQL status: OK\n'
            "01:00:01.000000 [debug] [Thread-1]: On " + node + ": COMMIT\n"
        )
        self.assertFalse(_operation(log, node, "orders", "incremental"))
