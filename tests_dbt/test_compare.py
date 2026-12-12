import random
import unittest
from collections import Counter
from dataclasses import FrozenInstanceError

import duckdb

from dataautopsy_dbt.compare import CompareError, Snapshot, compare, snapshot


class ComparatorTests(unittest.TestCase):
    def setUp(self):
        self.db = duckdb.connect(":memory:", config={"threads": "1"})
        self.db.execute('CREATE TABLE "reference" (id INTEGER, value VARCHAR)')
        self.db.execute('CREATE TABLE "actual" (id INTEGER, value VARCHAR)')

    def tearDown(self):
        self.db.close()

    def capture(self, ref, act, identity=("id",)):
        for name, rows in (("reference", ref), ("actual", act)):
            self.db.execute(f'DELETE FROM "{name}"')
            if rows:
                self.db.executemany(f'INSERT INTO "{name}" VALUES (?, ?)', rows)
        return compare(snapshot(self.db, "reference"), snapshot(self.db, "actual"), identity)

    def test_examples(self):
        cases = [
            ([(1, "A"), (2, "B")], [(1, "X"), (2, "B")], ("id",), 1, 1, True),
            ([(1, "A"), (1, "A")], [(1, "A")], (), 1, 0, None),
            ([(1, "A")], [(1, "A"), (1, "A")], (), 0, 1, None),
            ([(1, "A"), (1, "B")], [(1, "A"), (1, "C")], ("id",), 1, 1, False),
            ([(1, None)], [(1, None)], ("id",), 0, 0, True),
            ([(1, None)], [(1, "A")], ("id",), 1, 1, True),
            ([(None, "A")], [(None, "A")], ("id",), 0, 0, False),
            ([], [], ("id",), 0, 0, True),
            ([], [], ("missing",), 0, 0, False),
        ]
        for ref, act, identity, missing, extra, valid in cases:
            with self.subTest(ref=ref, act=act, identity=identity):
                result = self.capture(ref, act, identity)
                self.assertEqual(
                    (result["missing"], result["extra"], result["identity_valid"]),
                    (missing, extra, valid),
                )

    def test_random_bags_against_counter(self):
        values = [None, "", "A", "A", "B"]
        ids = [None, -2147483648, -1, 0, 1, 2147483647]
        for seed in range(40):
            rng = random.Random(seed)
            ref = [(rng.choice(ids), rng.choice(values)) for _ in range(rng.randrange(9))]
            act = [(rng.choice(ids), rng.choice(values)) for _ in range(rng.randrange(9))]
            for left, right in ((ref, act), (act, ref), (ref[::-1], act[::-1])):
                result = self.capture(left, right, ())
                expected_missing = sum((Counter(left) - Counter(right)).values())
                expected_extra = sum((Counter(right) - Counter(left)).values())
                self.assertEqual(
                    (result["missing"], result["extra"]), (expected_missing, expected_extra)
                )
                self.assertEqual(len(left) - len(right), expected_missing - expected_extra)

    def test_plain_except_loses_multiplicity(self):
        result = self.capture([(1, "A"), (1, "A")], [(1, "A")], ())
        plain = self.db.execute(
            'SELECT count(*) FROM (SELECT * FROM "reference" EXCEPT SELECT * FROM "actual")'
        ).fetchone()[0]
        self.assertEqual(plain, 0)
        self.assertEqual(result["missing"], 1)

    def test_schema_mismatches_and_unsupported(self):
        base = Snapshot((("id", "INTEGER"), ("value", "VARCHAR")), ((1, "A"),))
        for columns in (
            (("id", "BIGINT"), ("value", "VARCHAR")),
            (("value", "VARCHAR"), ("id", "INTEGER")),
            (("id", "INTEGER"),),
        ):
            result = compare(base, Snapshot(columns, ()), ("id",))
            self.assertFalse(result["schema_equal"])
            self.assertIsNone(result["identity_valid"])
            self.assertIsNone(result["missing"])
            self.assertIsNone(result["extra"])
        for columns in ((("v", "DOUBLE"),), (("x", "INTEGER"), ("x", "INTEGER"))):
            with self.assertRaises(CompareError) as error:
                compare(Snapshot(columns, ()), Snapshot(columns, ()), ())
            self.assertEqual(error.exception.reason, "unsupported")
        self.db.execute("CREATE TABLE doubles (v DOUBLE)")
        with self.assertRaises(CompareError) as error:
            snapshot(self.db, "doubles")
        self.assertEqual(error.exception.reason, "unsupported")

    def test_snapshot_frozen_and_quote_identifiers(self):
        self.db.execute('CREATE TABLE "odd""name" ("key" BIGINT, flag BOOLEAN)')
        self.db.execute('INSERT INTO "odd""name" VALUES (9223372036854775807, true)')
        frozen = snapshot(self.db, 'odd"name')
        self.db.execute('DELETE FROM "odd""name"')
        self.assertEqual(frozen.rows, ((9223372036854775807, True),))
        with self.assertRaises(FrozenInstanceError):
            frozen.rows = ()
        self.assertEqual(compare(frozen, frozen, ("key",))["missing"], 0)
        with self.assertRaises(CompareError) as error:
            snapshot(self.db, "nonexistent")
        self.assertEqual(error.exception.reason, "evidence_missing")


if __name__ == "__main__":
    unittest.main()
