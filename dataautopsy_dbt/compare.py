"""Frozen DuckDB output snapshots and exact multiset comparison."""

from dataclasses import dataclass

import duckdb


class CompareError(Exception):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class Snapshot:
    columns: tuple[tuple[str, str], ...]
    rows: tuple[tuple, ...]


_TYPES = frozenset({"INTEGER", "BIGINT", "VARCHAR", "BOOLEAN"})


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _validate_columns(columns: tuple[tuple[str, str], ...]) -> None:
    names = [name for name, _ in columns]
    if not names or len(set(names)) != len(names) or len({n.lower() for n in names}) != len(names):
        raise CompareError("unsupported")
    if any(kind not in _TYPES for _, kind in columns):
        raise CompareError("unsupported")


def snapshot(db: duckdb.DuckDBPyConnection, table: str) -> Snapshot:
    """Capture the ordered schema and all rows before subsequent writes."""
    try:
        cursor = db.execute(f"SELECT * FROM main.{_quote(table)}")
        columns = tuple((item[0], str(item[1])) for item in cursor.description)
        _validate_columns(columns)
        return Snapshot(columns, tuple(tuple(row) for row in cursor.fetchall()))
    except CompareError:
        raise
    except Exception:
        raise CompareError("evidence_missing") from None


def compare(reference: Snapshot, actual: Snapshot, identity: tuple[str, ...]) -> dict:
    """Compare schema and typed bags; return only aggregate observations."""
    _validate_columns(reference.columns)
    _validate_columns(actual.columns)
    result = {
        "actual_rows": len(actual.rows),
        "reference_rows": len(reference.rows),
        "schema_equal": reference.columns == actual.columns,
        "identity_valid": None,
        "missing": None,
        "extra": None,
    }
    if not result["schema_equal"]:
        return result

    columns = reference.columns
    projection = ", ".join(_quote(name) for name, _ in columns)
    definitions = ", ".join(f"{_quote(name)} {kind}" for name, kind in columns)
    placeholders = ", ".join(f"unnest(?::{kind}[])" for _, kind in columns)
    try:
        with duckdb.connect(":memory:", config={"threads": "1"}) as db:
            for name, snap in (("ref", reference), ("act", actual)):
                db.execute(f"CREATE TABLE {name} ({definitions})")
                if snap.rows:
                    db.execute(
                        f"INSERT INTO {name} SELECT {placeholders}",
                        [list(values) for values in zip(*snap.rows, strict=True)],
                    )
            for key, left, right in (("missing", "ref", "act"), ("extra", "act", "ref")):
                result[key] = db.execute(
                    f"SELECT count(*) FROM (SELECT {projection} FROM {left} "
                    f"EXCEPT ALL SELECT {projection} FROM {right})"
                ).fetchone()[0]
            if identity:
                names = {name for name, _ in columns}
                valid = len(set(identity)) == len(identity) and all(
                    name in names for name in identity
                )
                if valid:
                    keys = ", ".join(_quote(name) for name in identity)
                    nulls = " OR ".join(f"{_quote(name)} IS NULL" for name in identity)
                    for table in ("ref", "act"):
                        if db.execute(
                            f"SELECT EXISTS(SELECT 1 FROM {table} WHERE {nulls})"
                        ).fetchone()[0]:
                            valid = False
                            break
                        if db.execute(
                            f"SELECT EXISTS(SELECT 1 FROM {table} GROUP BY {keys} HAVING count(*) > 1)"
                        ).fetchone()[0]:
                            valid = False
                            break
                result["identity_valid"] = valid
        return result
    except Exception:
        raise CompareError("evidence_missing") from None
