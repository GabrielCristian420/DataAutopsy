import copy
import hashlib
import json
import runpy
import tempfile
import unittest
import uuid
from pathlib import Path

import duckdb

from dataautopsy_dbt.dbt import DbtError, _operation, _validate, execute, prepare


class EvidenceTests(unittest.TestCase):
    def test_strategy_operation_evidence(self):
        node = "model.parity_check.orders"
        prefix = f'01:00:00.000000 [debug] [Thread-1]: On {node}: /* {{"app": "dbt"}} */\n'
        suffix = f"\n01:00:01.000000 [debug] [Thread-1]: SQL status: OK\n01:00:02.000000 [debug] [Thread-1]: On {node}: COMMIT\n"
        insert = 'insert into "lab"."main"."orders" ("id") (select "id" from "orders__dbt_tmp")'
        delete = 'delete from "lab"."main"."orders"; '
        self.assertTrue(
            _operation(prefix + insert + suffix, node, "orders", "incremental", "append")
        )
        self.assertFalse(_operation(prefix + insert + suffix, node, "orders", "incremental"))
        self.assertTrue(
            _operation(prefix + delete + insert + suffix, node, "orders", "incremental")
        )
        self.assertFalse(
            _operation(prefix + delete + insert + suffix, node, "orders", "incremental", "append")
        )
        split = prefix + delete + suffix.split("01:00:02.000000")[0] + prefix + insert + suffix
        self.assertFalse(_operation(split, node, "orders", "incremental", "append"))
        self.assertFalse(
            _operation(prefix + insert + suffix, node, "orders", "incremental", "merge")
        )

    def test_manifest_strategy_and_key(self):
        invocation = str(uuid.uuid4())
        node_id = "model.parity_check.orders"
        relation = '"lab"."main"."orders"'
        node = {
            "depends_on": {"nodes": ["source.parity_check.fixture.sales"]},
            "database": "lab",
            "schema": "main",
            "alias": "orders",
            "relation_name": relation,
            "config": {
                "materialized": "incremental",
                "incremental_strategy": "append",
                "unique_key": None,
            },
        }
        manifest = {
            "metadata": {
                "invocation_id": invocation,
                "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                "dbt_version": "1.10.15",
                "adapter_type": "duckdb",
            },
            "nodes": {node_id: node},
        }
        results = {
            "metadata": {
                "invocation_id": invocation,
                "dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v6.json",
                "dbt_version": "1.10.15",
            },
            "results": [
                {
                    "unique_id": node_id,
                    "status": "success",
                    "relation_name": relation,
                    "timing": [{"name": "execute", "started_at": "x", "completed_at": "y"}],
                }
            ],
            "args": {"which": "run"},
        }
        log = f'01:00:00.000000 [debug] [Thread-1]: On {node_id}: /* {{"app": "dbt"}} */\ninsert into "lab"."main"."orders" ("id") (select "id" from "orders__dbt_tmp")\n01:00:01.000000 [debug] [Thread-1]: SQL status: OK\n01:00:02.000000 [debug] [Thread-1]: On {node_id}: COMMIT\n'
        args = (manifest, results, log, "orders", "none", "fixture", "sales", "incremental")
        self.assertEqual(_validate(*args, "append"), invocation)
        with self.assertRaises(DbtError):
            _validate(*args)
        node["config"]["unique_key"] = "id"
        self.assertEqual(
            _validate(
                manifest, results, log, "orders", "id", "fixture", "sales", "incremental", "append"
            ),
            invocation,
        )
        with self.assertRaises(DbtError):
            _validate(*args, "append")

    def test_report_strategy_consistency_and_legacy(self):
        verify = runpy.run_path(
            str(
                Path(__file__).resolve().parents[1]
                / ".agents/skills/dbt-incremental-parity/scripts/verify.py"
            )
        )["verify"]
        with tempfile.TemporaryDirectory() as tmp:
            model = Path(tmp) / "orders.sql"
            case = json.dumps(
                {
                    "version": 1,
                    "contract": "full_refresh_equivalence",
                    "id": "case",
                    "identity": [],
                    "batches": [{"id": "one", "rows": []}, {"id": "two", "rows": []}],
                }
            ).encode()
            sql = (
                b"{{ config(materialized='incremental', incremental_strategy='append') }}\n"
                b"select id from {{ source('fixture', 'sales') }} where unique_key = 'retail'"
            )
            model.write_bytes(sql)
            counter = iter(range(6))

            def evidence(mode):
                return {
                    "strategy": "append",
                    "operation_verified": True,
                    "source_verified": True,
                    "mode": mode,
                    "source_rows": 0,
                    "node_id": "model.parity_check.orders",
                    "invocation_id": str(next(counter)),
                    "artifact_sha256": {k: "0" * 64 for k in ("manifest", "results", "log")},
                }

            points = [
                {
                    "id": name,
                    "actual": evidence("seed" if i == 0 else "incremental"),
                    "reference": evidence("full_refresh"),
                    "actual_rows": 0,
                    "reference_rows": 0,
                    "schema_equal": True,
                    "identity_valid": None,
                    "missing": 0,
                    "extra": 0,
                }
                for i, name in enumerate(("one", "two", "retry"))
            ]
            report = {
                "version": 1,
                "run_id": "run",
                "versions": {
                    k: "1"
                    for k in ("python", "dbt-core", "dbt-duckdb", "duckdb", "dataautopsy-dbt")
                },
                "failed_at": None,
                "retry_changed": False,
                "exit_code": 0,
                "model_sha256": hashlib.sha256(sql).hexdigest(),
                "strategy": "append",
                "configured_key": "none",
                "case_sha256": hashlib.sha256(case).hexdigest(),
                "model": "orders",
                "case_id": "case",
                "identity": [],
                "checkpoints": points,
                "first_divergence": None,
                "reason": "equal",
                "status": "match",
            }
            verify(report, model, case, 0)
            with self.assertRaises(ValueError):
                verify(dict(report, configured_key="retail"), model, case, 0)
            bad = copy.deepcopy(report)
            bad["checkpoints"][1]["actual"]["strategy"] = "delete+insert"
            with self.assertRaises(ValueError):
                verify(bad, model, case, 0)
            del bad["checkpoints"][1]["actual"]["strategy"]
            with self.assertRaises(ValueError):
                verify(bad, model, case, 0)
            with self.assertRaises(ValueError):
                verify(dict(report, configured_key="id"), model, case, 0)
            keyed_sql = b"{{ config(incremental_strategy='append', unique_key='id') }}"
            model.write_bytes(keyed_sql)
            keyed_report = dict(
                report, model_sha256=hashlib.sha256(keyed_sql).hexdigest(), configured_key="id"
            )
            verify(keyed_report, model, case, 0)
            sql = b"{{ config(incremental_strategy='delete+insert', unique_key='id') }}"
            model.write_bytes(sql)
            report.update(model_sha256=hashlib.sha256(sql).hexdigest(), configured_key="id")
            del report["strategy"]
            for point in points:
                for side in ("actual", "reference"):
                    del point[side]["strategy"]
            verify(report, model, case, 0)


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
