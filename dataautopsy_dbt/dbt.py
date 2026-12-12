"""Run the supported dbt-duckdb matrix in a disposable, generated project.

This module assumes the caller has already checked the trusted model's scope.
It does not provide a sandbox for arbitrary SQL or Jinja.
"""

from __future__ import annotations

import hashlib
import importlib.metadata
import json
import os
import re
import signal
import subprocess
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


class DbtError(Exception):
    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason


_ID = re.compile(r"[a-z][a-z0-9_]{0,62}\Z")
_VERSIONS = {"dbt-core": "1.10.15", "dbt-duckdb": "1.10.1", "duckdb": "1.4.4"}


def _identifier(value: str) -> None:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise DbtError("unsupported", "Invalid identifier.")


def prepare(root: Path, model_path: Path, source_name: str, table: str) -> None:
    _identifier(source_name)
    _identifier(table)
    _identifier(model_path.stem)
    if model_path.suffix != ".sql" or model_path.is_symlink() or not model_path.is_file():
        raise DbtError("unsupported", "Invalid model file.")
    try:
        data = model_path.read_bytes()
        data.decode("utf-8")
        root.mkdir(parents=True, exist_ok=False)
        (root / "models").mkdir()
        (root / "models" / model_path.name).write_bytes(data)
        (root / "dbt_project.yml").write_text(
            "name: parity_check\nversion: '1.0'\nconfig-version: 2\nprofile: parity_check\nmodel-paths: ['models']\n",
            encoding="utf-8",
        )
        (root / "profiles.yml").write_text(
            "parity_check:\n  target: local\n  outputs:\n    local:\n      type: duckdb\n      path: lab.duckdb\n      schema: main\n      threads: 1\n",
            encoding="utf-8",
        )
        # Validated identifiers are also JSON strings, a valid YAML scalar.
        (root / "models" / "sources.yml").write_text(
            f"version: 2\nsources:\n  - name: {json.dumps(source_name)}\n    schema: main\n    tables:\n      - name: {json.dumps(table)}\n",
            encoding="utf-8",
        )
    except (OSError, UnicodeError) as exc:
        raise DbtError("unsupported", "Could not prepare the dbt project.") from exc


def _versions() -> None:
    try:
        if any(importlib.metadata.version(k) != v for k, v in _VERSIONS.items()):
            raise DbtError("dependency", "Unsupported dbt dependency versions.")
    except importlib.metadata.PackageNotFoundError as exc:
        raise DbtError("dependency", "Required dbt dependencies are unavailable.") from exc


def _events(log: str):
    # dbt's pinned text log starts every event with a timestamp and level.
    pattern = r"(?m)^\d\d:\d\d:\d\d\.\d+ \[debug\] \[[^\n]*?\]: "
    parts = re.split(pattern, log)
    return parts


def _sql_without_comments_or_strings(sql: str) -> str:
    return re.sub(r"/\*.*?\*/|--[^\n]*|'(?:''|[^'])*'", " ", sql, flags=re.S)


def _operation(log: str, node: str, model: str, mode: str, strategy: str = "delete+insert") -> bool:
    if strategy not in ("delete+insert", "append"):
        return False
    events = _events(log)
    target = r'"lab"\s*\.\s*"main"\s*\.\s*"' + re.escape(model) + r'"'
    commit = next(
        (
            i
            for i, e in enumerate(events)
            if re.match(r"On " + re.escape(node) + r": COMMIT\s*$", e.strip())
        ),
        None,
    )
    if commit is None:
        return False
    if mode == "incremental" and strategy == "append":
        for i, event in enumerate(events[:commit]):
            if (
                event.startswith("On " + node + ": ")
                and '/* {"app": "dbt"' in event
                and i + 1 < commit
                and events[i + 1].startswith("SQL status: OK")
                and re.search(
                    r"\bdelete\s+from\s+" + target, _sql_without_comments_or_strings(event), re.I
                )
            ):
                return False
    for i, event in enumerate(events[:commit]):
        # Adapter SQL must be the statement submitted by this node and followed by
        # dbt's successful SQL status, not merely a compiled SQL or comment.
        if not event.startswith("On " + node + ": ") or '/* {"app": "dbt"' not in event:
            continue
        if i + 1 >= commit or not events[i + 1].startswith("SQL status: OK"):
            continue
        sql = _sql_without_comments_or_strings(event)
        if mode == "incremental":
            delete = re.search(r"\bdelete\s+from\s+" + target, sql, re.I)
            insert = re.search(
                r"\binsert\s+into\s+"
                + target
                + r"\s*\(.*?\)\s*\(?\s*select\b.*?\bfrom\s+"
                + r'"'
                + re.escape(model)
                + r'__dbt_tmp[a-z0-9_]*"',
                sql,
                re.I | re.S,
            )
            if insert and (
                (strategy == "append" and not delete)
                or (strategy == "delete+insert" and delete and delete.start() < insert.start())
            ):
                return True
        elif re.search(r"\bcreate\s+(?:or\s+replace\s+)?table\s+" + target + r"\s+as\b", sql, re.I):
            return True
    return False


def _validate(
    manifest: dict,
    results: dict,
    log: str,
    model: str,
    key: str,
    source_name: str,
    table: str,
    mode: str,
    strategy: str = "delete+insert",
) -> str:
    try:

        def require(condition):
            if not condition:
                raise ValueError("Invalid execution evidence")

        mm, rm = manifest["metadata"], results["metadata"]
        invocation = str(uuid.UUID(mm["invocation_id"]))
        require(invocation == rm["invocation_id"])
        require(mm["dbt_schema_version"] == "https://schemas.getdbt.com/dbt/manifest/v12.json")
        require(rm["dbt_schema_version"] == "https://schemas.getdbt.com/dbt/run-results/v6.json")
        require(mm["dbt_version"] == rm["dbt_version"] == "1.10.15")
        require(mm["adapter_type"] == "duckdb")
        node_id = f"model.parity_check.{model}"
        node = manifest["nodes"][node_id]
        require(node["depends_on"]["nodes"] == [f"source.parity_check.{source_name}.{table}"])
        require((node["database"], node["schema"], node["alias"]) == ("lab", "main", model))
        relation = f'"lab"."main"."{model}"'
        require(node["relation_name"] == relation)
        config = node["config"]
        require(strategy in ("delete+insert", "append"))
        expected_key = None if strategy == "append" and key == "none" else key
        require(
            (config["materialized"], config["incremental_strategy"], config["unique_key"])
            == ("incremental", strategy, expected_key)
        )
        require(
            config.get("full_refresh") is None
            and not config.get("pre-hook")
            and not config.get("post-hook")
        )
        rows = results["results"]
        require(
            len(rows) == 1 and rows[0]["unique_id"] == node_id and rows[0]["status"] == "success"
        )
        require(rows[0]["relation_name"] == relation)
        require(
            any(
                t["name"] == "execute" and t.get("started_at") and t.get("completed_at")
                for t in rows[0]["timing"]
            )
        )
        args = results["args"]
        require(
            args["which"] == "run"
            and bool(args.get("full_refresh", False)) == (mode == "full_refresh")
        )
        require(_operation(log, node_id, model, mode, strategy))
        return invocation
    except (KeyError, TypeError, ValueError, IndexError, AttributeError) as exc:
        raise DbtError(
            "evidence_missing", "The dbt execution evidence is incomplete or inconsistent."
        ) from exc


def _terminate(process):
    if process.poll() is None:
        if os.name == "nt":
            subprocess.run(
                [
                    os.path.join(
                        os.environ.get("SYSTEMROOT", r"C:\Windows"), "System32", "taskkill.exe"
                    ),
                    "/PID",
                    str(process.pid),
                    "/T",
                    "/F",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
            if process.poll() is None:
                process.kill()
        else:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    process.wait()


class Worker:
    """Keep imports warm, with a bounded wait for each independent dbt invocation."""

    def __init__(self):
        self.process = None
        self.reader = ThreadPoolExecutor(max_workers=1)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
        self.reader.shutdown()

    def close(self):
        process, self.process = self.process, None
        if process is not None:
            try:
                process.stdin.close()
                process.wait(timeout=5)
            except (OSError, subprocess.TimeoutExpired):
                _terminate(process)
            finally:
                process.stdout.close()

    def invoke(self, root, env, args, timeout):
        if self.process is None:
            self.process = subprocess.Popen(
                [sys.executable, "-I", "-X", "utf8", str(Path(__file__).with_name("_worker.py"))],
                cwd=root,
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                start_new_session=(os.name != "nt"),
                creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
            )
        process = self.process
        request = json.dumps([str(root), args, env["HOME"], env["TEMP"]]).encode("ascii")
        try:
            process.stdin.write(request + b"\n")
            process.stdin.flush()
            if self.reader.submit(process.stdout.readline).result(timeout=timeout) == b"ok\n":
                return
        except TimeoutError as exc:
            _terminate(process)
            self.close()
            raise DbtError("timeout", "dbt execution timed out.") from exc
        except OSError:
            pass
        self.close()
        raise DbtError("dbt_failed", "dbt execution failed.")


def execute(
    root: Path,
    model: str,
    configured_key: str,
    source_name: str,
    table: str,
    mode: str,
    timeout_s: int,
    strategy: str = "delete+insert",
    worker: Worker | None = None,
) -> dict:
    for value in (model, configured_key, source_name, table):
        _identifier(value)
    if (
        mode not in ("seed", "incremental", "full_refresh")
        or not isinstance(timeout_s, int)
        or isinstance(timeout_s, bool)
        or not 1 <= timeout_s <= 900
    ):
        raise DbtError("unsupported", "Invalid execution options.")
    _versions()
    root = root.resolve()
    # Unique locations prohibit stale artifacts and partial parse reuse.
    run_dir = root / ".invocations" / uuid.uuid4().hex
    target, logs, home, temp = (run_dir / name for name in ("target", "logs", "home", "temp"))
    for directory in (target, logs, home, temp):
        directory.mkdir(parents=True)
    env = {
        k: os.environ[k]
        for k in ("SYSTEMROOT", "WINDIR", "PATH", "PATHEXT", "COMSPEC")
        if k in os.environ
    }
    env.update(
        {
            "HOME": str(home),
            "USERPROFILE": str(home),
            "TMP": str(temp),
            "TEMP": str(temp),
            "TMPDIR": str(temp),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "DBT_USE_COLORS": "false",
            "DBT_USE_COLORS_FILE": "false",
            "PYTHONIOENCODING": "utf-8",
        }
    )
    args = [
        "--quiet",
        "run",
        "--profiles-dir",
        str(root),
        "--no-version-check",
        "--no-partial-parse",
        "--target-path",
        str(target),
        "--log-path",
        str(logs),
        "--select",
        model,
    ]
    if mode == "full_refresh":
        args.append("--full-refresh")
    try:
        if worker is not None:
            worker.invoke(root, env, args, timeout_s)
        else:
            process = subprocess.Popen(
                [sys.executable, "-c", "from dbt.cli.main import cli; cli()", *args],
                cwd=root,
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=(os.name != "nt"),
                creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
            )
            try:
                if process.wait(timeout=timeout_s):
                    raise DbtError("dbt_failed", "dbt execution failed.")
            except subprocess.TimeoutExpired as exc:
                _terminate(process)
                raise DbtError("timeout", "dbt execution timed out.") from exc
        files = {
            "manifest": target / "manifest.json",
            "results": target / "run_results.json",
            "log": logs / "dbt.log",
        }
        raw = {name: path.read_bytes() for name, path in files.items()}
        manifest, results = (json.loads(raw[name]) for name in ("manifest", "results"))
        invocation = _validate(
            manifest,
            results,
            raw["log"].decode("utf-8"),
            model,
            configured_key,
            source_name,
            table,
            mode,
            strategy,
        )
        import duckdb

        con = duckdb.connect(str(root / "lab.duckdb"), read_only=True)
        try:
            exists = con.execute(
                "select count(*) from information_schema.tables where table_catalog = 'lab' and table_schema = 'main' and table_name = ? and table_type = 'BASE TABLE'",
                [model],
            ).fetchone()[0]
        finally:
            con.close()
        if exists != 1:
            raise DbtError("evidence_missing", "The dbt output table is missing.")
        return {
            "invocation_id": invocation,
            "node_id": f"model.parity_check.{model}",
            "mode": mode,
            "operation_verified": True,
            "strategy": strategy,
            "artifact_sha256": {
                name: hashlib.sha256(data).hexdigest() for name, data in raw.items()
            },
        }
    except DbtError:
        raise
    except (OSError, ValueError, UnicodeError, KeyError) as exc:
        raise DbtError("evidence_missing", "The dbt execution evidence is unavailable.") from exc
