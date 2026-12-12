import json
import tempfile
import unittest
from dataclasses import FrozenInstanceError
from pathlib import Path

from dataautopsy_dbt.contract import ContractError, load_case, validate_scope

EXAMPLES = Path(__file__).resolve().parents[1] / "examples" / "dbt"


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "case.json"
        self.data = json.loads((EXAMPLES / "cases/orders.json").read_text(encoding="utf-8"))
        self.write()
        self.case = load_case(self.path)

    def write(self):
        self.path.write_text(json.dumps(self.data), encoding="utf-8")

    def invalid(self):
        self.write()
        with self.assertRaises(ContractError) as caught:
            load_case(self.path)
        self.assertEqual(caught.exception.reason, "invalid_case")

    def unsupported(self, model, key="order_id"):
        with self.assertRaises(ContractError) as caught:
            validate_scope(model.encode(), key, self.case)
        self.assertEqual(caught.exception.reason, "unsupported")
        self.assertNotIn("SECRET", str(caught.exception))

    def test_examples(self):
        for model, case, key in [
            ("by_order", "orders", "order_id"),
            ("by_customer", "orders", "customer_id"),
            ("by_arrival", "events", "event_id"),
            ("by_event_time", "events", "event_id"),
        ]:
            with self.subTest(model=model):
                loaded = load_case(EXAMPLES / "cases" / (case + ".json"))
                validate_scope((EXAMPLES / "models" / (model + ".sql")).read_bytes(), key, loaded)
        self.assertIsInstance(self.case.batches[0].rows[0], tuple)
        with self.assertRaises(FrozenInstanceError):
            self.case.id = "x"

    def test_types_and_unknown_fields(self):
        for mutation in (
            lambda d: d.update(version=True),
            lambda d: d.update(extra=1),
            lambda d: d["source"]["columns"][0].update(type="REAL"),
            lambda d: d["batches"][0]["rows"][0].__setitem__(0, True),
            lambda d: d["batches"][0]["rows"][0].__setitem__(0, 2**31),
            lambda d: d["batches"][0].update(id="retry"),
            lambda d: d.update(identity=["order_id", "order_id"]),
        ):
            with self.subTest(mutation=mutation):
                self.data = json.loads((EXAMPLES / "cases/orders.json").read_text())
                mutation(self.data)
                self.invalid()

    def test_bad_json_and_missing_file(self):
        for raw in ('{"version":1,"version":1}', '{"x":NaN}', "not json"):
            self.path.write_text(raw)
            with self.assertRaises(ContractError) as caught:
                load_case(self.path)
            self.assertEqual(caught.exception.reason, "invalid_case")
        with self.assertRaises(ContractError):
            load_case(self.path.parent / "missing")

    def test_varchar_requires_unicode_scalar_values(self):
        self.data["source"]["columns"][1]["type"] = "VARCHAR"
        for batch in self.data["batches"]:
            batch["rows"][0][1] = "Sibiu \U0001f4e6"
        self.write()
        self.assertEqual(load_case(self.path).batches[0].rows[0][1], "Sibiu \U0001f4e6")
        for invalid in ("\ud800", "\udfff"):
            self.data["batches"][0]["rows"][0][1] = invalid
            self.invalid()

    def test_supported_select(self):
        validate_scope(
            b"{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='order_id') }} select order_id, customer_id + 1 as value from {{ source('fixture', 'sales') }} where arrival > 0",
            "order_id",
            self.case,
        )

    def test_ingestion_metadata_and_literal_json_fields(self):
        self.data["source"]["columns"][2]["name"] = "_ingested_at"
        self.write()
        case = load_case(self.path)
        model = (EXAMPLES / "models/by_order.sql").read_text().replace("arrival", "_ingested_at")
        query = model.replace("customer_id", "payload->>'name' as customer_name")
        validate_scope(query.encode(), "order_id", case)
        for expr in ("payload->>name", "payload->>'$.items[*]'", "payload->>read_csv('x')"):
            with self.assertRaises(ContractError):
                validate_scope(query.replace("payload->>'name'", expr).encode(), "order_id", case)
        self.data["source"]["columns"][2]["name"] = "__da_source"
        self.invalid()

    def test_reject_unsafe_and_unsupported_sql(self):
        model = (EXAMPLES / "models/by_order.sql").read_text()
        for bad in (
            model + "; drop table SECRET",
            model + " -- SECRET",
            model.replace("select order_id", "select read_csv('SECRET')"),
            model.replace("source('fixture', 'sales')", "ref('SECRET')"),
            model.replace("'sales'", "'SECRET'"),
            model.replace("unique_key='order_id'", "unique_key='order_id', post_hook='SECRET'"),
            model.replace("from {{ source", "from other join {{ source"),
            model.replace("{{ this }}", "external_table"),
            model + " {{ var('SECRET') }}",
            model.replace("select order_id", "select random()"),
        ):
            with self.subTest(bad=bad):
                self.unsupported(bad)
        self.unsupported(model, "customer_id")


if __name__ == "__main__":
    unittest.main()
