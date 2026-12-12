"""Drive the same SQL over a persistent table and clean prefix rebuilds."""

import hashlib
import json
import platform
import re
from collections import Counter
from contextlib import nullcontext
from dataclasses import replace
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
    # Bind one typed list per column. A single statement handles the entire batch.
    parameters = ", ".join(f"unnest(?::{c.type}[])" for c in case.columns)
    path = _database(root)
    if first == path.exists():
        raise CheckError("evidence_missing")
    with duckdb.connect(str(path), config={"threads": 1}) as con:
        con.execute("BEGIN")
        if first:
            con.execute(f'CREATE TABLE main."{case.table}" ({columns})')
        con.execute(
            f'INSERT INTO main."{case.table}" SELECT {parameters}',
            [list(values) for values in zip(*rows, strict=True)],
        )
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


def _run_side(root, case, expected, result, mode, previous, timeout, seen, worker):
    model = result["model"]
    before = _inspect(root, case, expected, model, require_target=previous is not None)
    if previous is not None and not _same(previous, before):
        raise CheckError("evidence_missing")
    evidence = dbt.execute(
        root,
        model,
        result["configured_key"],
        case.source_name,
        case.table,
        mode,
        timeout,
        strategy=result["strategy"],
        worker=worker,
    )
    invocation = evidence.get("invocation_id")
    if (
        not invocation
        or invocation in seen
        or evidence.get("mode") != mode
        or evidence.get("strategy") != result["strategy"]
        or evidence.get("operation_verified") is not True
    ):
        raise CheckError("evidence_missing")
    seen.add(invocation)
    after = _inspect(root, case, expected, model, require_target=True)
    evidence.update(source_rows=len(expected.rows), source_verified=True)
    return after, evidence


def _checkpoints(
    base, sql, case: Case, result, timeout, observations=None, progress=None, worker=None
):
    inc = base / "inc"
    dbt.prepare(inc, sql, case.source_name, case.table)
    prefix = []
    previous = None
    seen = set()
    for pos, batch in enumerate((*case.batches, None)):
        checkpoint = batch.id if batch else "retry"
        if progress:
            progress(f"Checking checkpoint {checkpoint}...\n")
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
            inc,
            case,
            expected,
            result,
            "incremental" if pos else "seed",
            previous,
            timeout,
            seen,
            worker,
        )
        reference, clean_run = _run_side(
            ref, case, expected, result, "full_refresh", None, timeout, seen, worker
        )
        diff = compare(reference, actual, case.identity)
        if observations is not None and diff["schema_equal"]:
            missing = Counter(reference.rows) - Counter(actual.rows)
            if observations.get("witness") is None and missing and diff["identity_valid"] is True:
                observations["witness"] = min(
                    missing, key=lambda row: json.dumps(row, ensure_ascii=True)
                )
                observations["columns"] = reference.columns
                observations["checkpoint"] = checkpoint
            if checkpoint == observations.get("target_checkpoint"):
                observations["target_missing"] = (
                    reference.columns == observations["columns"]
                    and observations["witness"] in missing
                    and diff["identity_valid"] is True
                )
            if checkpoint == "retry":
                observations["retry_missing"] = (
                    reference.columns == observations.get("columns")
                    and observations.get("witness") in missing
                )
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
    result["strategy"] = validate_scope(raw, key, case)
    return frozen, case


def _case_json(case):
    return {
        "version": 1,
        "id": case.id,
        "contract": "full_refresh_equivalence",
        "source": {
            "name": case.source_name,
            "table": case.table,
            "columns": [{"name": c.name, "type": c.type} for c in case.columns],
        },
        "identity": list(case.identity),
        "batches": [{"id": b.id, "rows": [list(row) for row in b.rows]} for b in case.batches],
    }


def _reduce(
    base, frozen, case, result, timeout, original, max_attempts, progress=None, worker=None
):
    """Search deterministically; publish only a freshly verified, strictly smaller case."""
    metadata = {
        "status": "inapplicable",
        "attempts": 0,
        "max_attempts": max_attempts,
        "original_rows": sum(len(b.rows) for b in case.batches),
        "final_rows": None,
    }
    if (
        result["status"] != "mismatch"
        or result["reason"] != "row_diff"
        or original.get("checkpoint") != result["first_divergence"]
        or not isinstance(original.get("retry_missing"), bool)
    ):
        return metadata, None

    witness = original["witness"]
    columns = original["columns"]

    def evaluate(candidate):
        metadata["attempts"] += 1
        if progress:
            progress(f"Evaluating reduction {metadata['attempts']}/{max_attempts}...\n")
        trial = dict(
            model=result["model"],
            configured_key=result["configured_key"],
            strategy=result.get("strategy", "delete+insert"),
            checkpoints=[],
            failed_at=None,
            first_divergence=None,
            retry_changed=None,
            reason="internal_error",
        )
        observed = {
            "witness": witness,
            "columns": columns,
            "target_checkpoint": result["first_divergence"],
        }
        try:
            arguments = (
                base / f"candidate-{metadata['attempts']}",
                frozen,
                candidate,
                trial,
                timeout,
                observed,
            )
            _checkpoints(*arguments, progress=progress, worker=worker)
        except (ContractError, CompareError, dbt.DbtError, CheckError, OSError, duckdb.Error):
            return False
        return (
            trial["reason"] == result["reason"]
            and trial["first_divergence"] == result["first_divergence"]
            and trial["retry_changed"] == result["retry_changed"]
            and observed.get("target_missing") is True
            and observed.get("retry_missing") == original.get("retry_missing")
        )

    current = case
    # First try retaining the configured-key group containing the witness. This
    # is only a heuristic; the complete check certifies any accepted candidate.
    names = [name for name, _ in columns]
    source_names = [c.name for c in case.columns]
    if result["configured_key"] in names and result["configured_key"] in source_names:
        value = witness[names.index(result["configured_key"])]
        index = source_names.index(result["configured_key"])
        batches = tuple(
            replace(b, rows=tuple(row for row in b.rows if row[index] == value))
            for b in case.batches
        )
        if (
            all(b.rows for b in batches)
            and sum(len(b.rows) for b in batches) < metadata["original_rows"]
        ):
            candidate = replace(case, batches=batches)
            if metadata["attempts"] < max_attempts - 1 and evaluate(candidate):
                current = candidate

    while metadata["attempts"] < max_attempts - 1:
        accepted = False
        for batch_index, batch in enumerate(current.batches):
            if len(batch.rows) <= 1:
                continue
            for row_index in range(len(batch.rows)):
                batches = list(current.batches)
                batches[batch_index] = replace(
                    batch, rows=batch.rows[:row_index] + batch.rows[row_index + 1 :]
                )
                candidate = replace(current, batches=tuple(batches))
                if evaluate(candidate):
                    current, accepted = candidate, True
                    break
                if metadata["attempts"] >= max_attempts - 1:
                    break
            if accepted or metadata["attempts"] >= max_attempts - 1:
                break
        if not accepted:
            break

    final_rows = sum(len(b.rows) for b in current.batches)
    if final_rows < metadata["original_rows"] and evaluate(current):
        data = _case_json(current)
        try:
            encoded = (json.dumps(data, separators=(",", ":")) + "\n").encode("utf-8")
            if len(encoded) > 2 * 1024 * 1024:
                raise ValueError("case exceeds input limit")
            replay = base / "minimized-case.json"
            replay.write_bytes(encoded)
            decoded = load_case(replay)
            if decoded != current:
                raise ValueError("case round trip failed")
            validate_scope(frozen.read_bytes(), result["configured_key"], decoded)
        except (ContractError, OSError, ValueError):
            metadata["status"] = "no_verified_reduction"
            return metadata, None
        metadata.update(status="verified", final_rows=final_rows)
        return metadata, data
    metadata["status"] = "no_verified_reduction"
    return metadata, None


def _check(
    model: Path,
    case_file: Path,
    key: str,
    timeout: int,
    minimize: bool,
    max_attempts: int,
    progress=None,
    fresh_process=False,
):
    versions = {"python": platform.python_version()}
    minimized = None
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
        with (
            TemporaryDirectory(prefix="dataautopsy-") as tmp,
            nullcontext() if fresh_process else dbt.Worker() as worker,
        ):
            base = Path(tmp)
            frozen, case = _validated_inputs(model, case_file, key, result, base)
            observations = {} if minimize else None
            _checkpoints(base, frozen, case, result, timeout, observations, progress, worker)
            result["failed_at"] = None
            if result["first_divergence"] is not None:
                result.update(status="mismatch", exit_code=1)
            else:
                result.update(status="match", exit_code=0, reason="equal")
            if minimize:
                try:
                    result["minimization"], minimized = _reduce(
                        base,
                        frozen,
                        case,
                        result,
                        timeout,
                        observations,
                        max_attempts,
                        progress,
                        worker,
                    )
                except Exception:
                    # Reduction is optional; never replace the completed check result.
                    result["minimization"] = {
                        "status": "error",
                        "attempts": None,
                        "max_attempts": max_attempts,
                        "original_rows": sum(len(b.rows) for b in case.batches),
                        "final_rows": None,
                    }
    except (ContractError, CompareError, dbt.DbtError, CheckError) as error:
        result["reason"] = error.reason
    except PackageNotFoundError:
        result["reason"] = "dependency"
    except (OSError, duckdb.Error):
        result["reason"] = "evidence_missing"
    if minimize and "minimization" not in result:
        result["minimization"] = {
            "status": "inapplicable",
            "attempts": 0,
            "max_attempts": max_attempts,
            "original_rows": None,
            "final_rows": None,
        }
    return result, minimized


def check(
    model: Path, case_file: Path, key: str, timeout: int, progress=None, fresh_process=False
) -> dict:
    return _check(model, case_file, key, timeout, False, 0, progress, fresh_process)[0]


def check_minimized(
    model: Path,
    case_file: Path,
    key: str,
    timeout: int,
    max_attempts: int,
    progress=None,
    fresh_process=False,
):
    return _check(model, case_file, key, timeout, True, max_attempts, progress, fresh_process)
