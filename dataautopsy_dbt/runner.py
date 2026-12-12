"""Drive the same SQL over a persistent table and clean prefix rebuilds."""

import hashlib
import platform
import re
from collections import Counter
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb

from . import dbt
from .compare import CompareError, Snapshot, compare, snapshot
from .contract import Case, ContractError, load_case, validate_scope

SUPPORTED = {"dbt-core": "1.10.15", "dbt-duckdb": "1.10.1", "duckdb": "1.4.4"}


class CheckError(Exception):
    def __init__(self, reason):
        self.reason = reason
        super().__init__(reason)


def _same(left: Snapshot, right: Snapshot) -> bool:
    return left.columns == right.columns and Counter(left.rows) == Counter(right.rows)


def _database(root):
    return root / "lab.duckdb"


def _append(root, case, rows, *, first):
    # Identifiers and types have passed the v1 grammar. Values are always bound.
    columns = ", ".join(f'"{c.name}" {c.type}' for c in case.columns)
    parameters = ", ".join("?" for _ in case.columns)
    path = _database(root)
    if first == path.exists():
        raise CheckError("evidence_missing")
    with duckdb.connect(str(path), config={"threads": 1}) as con:
        con.execute("BEGIN")
        if first:
            con.execute(f'CREATE TABLE main."{case.table}" ({columns})')
        con.executemany(f'INSERT INTO main."{case.table}" VALUES ({parameters})', rows)
        con.execute("COMMIT")


def _inspect(root, case, expected, model, *, require_target):
    with duckdb.connect(str(_database(root)), read_only=True, config={"threads": 1}) as con:
        if not _same(snapshot(con, case.table), expected):
            raise CheckError("source_changed")
        found = con.execute(
            "SELECT table_type FROM information_schema.tables "
            "WHERE table_schema = 'main' AND table_name = ?",
            [model],
        ).fetchall()
        if found != ([("BASE TABLE",)] if require_target else []):
            raise CheckError("evidence_missing")
        if require_target:
            return snapshot(con, model)


def _run_side(root, case, expected, result, mode, previous, timeout, seen):
    model = result["model"]
    before = _inspect(root, case, expected, model, require_target=previous is not None)
    if previous is not None and not _same(previous, before):
        raise CheckError("evidence_missing")
    evidence = dbt.execute(
        root, model, result["configured_key"], case.source_name, case.table, mode, timeout
    )
    invocation = evidence.get("invocation_id")
    if (
        not invocation
        or invocation in seen
        or evidence.get("mode") != mode
        or evidence.get("operation_verified") is not True
    ):
        raise CheckError("evidence_missing")
    seen.add(invocation)
    after = _inspect(root, case, expected, model, require_target=True)
    evidence.update(source_rows=len(expected.rows), source_verified=True)
    return after, evidence


def _checkpoints(base, sql, case: Case, result, timeout):
    inc = base / "inc"
    dbt.prepare(inc, sql, case.source_name, case.table)
    prefix = []
    previous = None
    seen = set()
    for pos, batch in enumerate((*case.batches, None)):
        checkpoint = batch.id if batch else "retry"
        result["failed_at"] = checkpoint
        if batch:
            prefix.extend(batch.rows)
            _append(inc, case, batch.rows, first=not pos)
        expected = Snapshot(tuple((c.name, c.type) for c in case.columns), tuple(prefix))
        ref = base / "ref" / str(pos)
        dbt.prepare(ref, sql, case.source_name, case.table)
        _append(ref, case, prefix, first=True)
        if _database(inc).samefile(_database(ref)):
            raise CheckError("evidence_missing")

        actual, live_run = _run_side(
            inc, case, expected, result, "incremental" if pos else "seed", previous, timeout, seen
        )
        reference, clean_run = _run_side(
            ref, case, expected, result, "full_refresh", None, timeout, seen
        )
        diff = compare(reference, actual, case.identity)
        result["checkpoints"].append(
            dict(id=checkpoint, **diff, actual=live_run, reference=clean_run)
        )
        if batch is None:
            result["retry_changed"] = not _same(previous, actual)
        previous = actual
        if not diff["schema_equal"]:
            reason = "schema_diff"
        elif diff["missing"] or diff["extra"]:
            reason = "row_diff"
        elif result["retry_changed"]:
            reason = "retry_changed"
        else:
            reason = None
        if reason and result["first_divergence"] is None:
            result.update(first_divergence=checkpoint, reason=reason)
        if diff["identity_valid"] is False:
            raise CheckError("invalid_identity")


def _validated_inputs(model, case_file, key, result, base):
    if (
        not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", model.stem)
        or not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", key)
        or model.suffix != ".sql"
        or not model.is_file()
        or any(p.is_symlink() for p in (model, *model.absolute().parents))
        or model.stat().st_size > 256 * 1024
    ):
        raise CheckError("unsupported")
    case = load_case(case_file)
    raw = model.read_bytes()
    if model.stem == case.table:
        raise CheckError("unsupported")
    # Freeze bytes in the owned workspace so changes between steps cannot affect a run.
    frozen = base / model.name
    frozen.write_bytes(raw)
    case_copy = base / "input.json"
    with case_file.open("rb") as stream:
        case_copy.write_bytes(stream.read(2 * 1024 * 1024 + 1))
    if load_case(case_copy) != case:
        raise CheckError("invalid_case")
    result.update(
        model=model.stem,
        configured_key=key,
        identity=list(case.identity),
        case_id=case.id,
        model_sha256=hashlib.sha256(raw).hexdigest(),
        case_sha256=hashlib.sha256(case_copy.read_bytes()).hexdigest(),
    )
    validate_scope(raw, key, case)
    return frozen, case


def check(model: Path, case_file: Path, key: str, timeout: int) -> dict:
    versions = {"python": platform.python_version()}
    result = dict(
        version=1,
        run_id=str(uuid4()),
        status="inconclusive",
        exit_code=2,
        reason="internal_error",
        failed_at="preflight",
        first_divergence=None,
        retry_changed=None,
        case_id=None,
        model=None,
        configured_key=None,
        identity=None,
        model_sha256=None,
        case_sha256=None,
        versions=versions,
        checkpoints=[],
    )
    try:
        for name in (*SUPPORTED, "dataautopsy-dbt"):
            versions[name] = version(name)
        if any(versions[name] != required for name, required in SUPPORTED.items()):
            raise CheckError("dependency")
        with TemporaryDirectory(prefix="dataautopsy-") as tmp:
            base = Path(tmp)
            frozen, case = _validated_inputs(model, case_file, key, result, base)
            _checkpoints(base, frozen, case, result, timeout)
        result["failed_at"] = None
        if result["first_divergence"] is not None:
            result.update(status="mismatch", exit_code=1)
        else:
            result.update(status="match", exit_code=0, reason="equal")
    except (ContractError, CompareError, dbt.DbtError, CheckError) as error:
        result["reason"] = error.reason
    except PackageNotFoundError:
        result["reason"] = "dependency"
    except (OSError, duckdb.Error):
        result["reason"] = "evidence_missing"
    return result
