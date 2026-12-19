"""Check consistency of a fresh local DataAutopsy report. Standard library only."""

import argparse
import hashlib
import json
import re
from pathlib import Path


def require(condition):
    if not condition:
        raise ValueError("inconsistent evidence")


def count(n):
    require(type(n) is int and n >= 0)
    return n


def verify(report, model, case, code):
    """Check the supplied bytes and process exit against recorded observations."""
    data = json.loads(case)
    require(count(report["version"]) == count(data["version"]) == 1)
    require(data["contract"] == "full_refresh_equivalence")
    require(isinstance(report["run_id"], str) and report["run_id"].strip())
    for package in ("python", "dbt-core", "dbt-duckdb", "duckdb", "dataautopsy-dbt"):
        require(isinstance(report["versions"][package], str) and report["versions"][package])
    require(report["failed_at"] is None and type(report["retry_changed"]) is bool)
    require(code in (0, 1) and count(report["exit_code"]) == code)
    sql = model.read_bytes()
    require(report["model_sha256"] == hashlib.sha256(sql).hexdigest())
    strategy = report.get("strategy", "delete+insert")
    require(strategy in ("delete+insert", "append"))
    # In v1 only the leading literal config sets the key, not a SQL filter on unique_key.
    config = re.match(r"\s*\{\{\s*config\s*\(([^(){}]*)\)\s*\}\}", sql.decode("utf-8"))
    require(config)
    configured_strategy = re.search(r"""\bincremental_strategy\s*=\s*['"]([^'"]+)['"]""", config[1])
    require(configured_strategy and configured_strategy[1] == strategy)
    key = re.search(r"""\bunique_key\s*=\s*['"]([a-z][a-z0-9_]*)['"]""", config[1])
    require(report["configured_key"] == (key[1] if key else "none"))
    require(key or strategy == "append")
    require(report["case_sha256"] == hashlib.sha256(case).hexdigest())
    require(report["model"] == model.stem and report["case_id"] == data["id"])
    require(report["identity"] == data["identity"])
    require(2 <= len(data["batches"]) <= 8)
    seen = set()
    rows = 0
    first, reason = None, "equal"
    for i, (batch, point) in enumerate(
        zip([*data["batches"], {"id": "retry", "rows": []}], report["checkpoints"], strict=True)
    ):
        rows += len(batch["rows"])
        require(point["id"] == batch["id"])
        for side, mode in (
            ("actual", "incremental" if i else "seed"),
            ("reference", "full_refresh"),
        ):
            run = point[side]
            require(isinstance(run, dict))
            require(
                (
                    run.get("strategy")
                    if "strategy" in report
                    else run.get("strategy", "delete+insert")
                )
                == strategy
            )
            require(run["operation_verified"] is True and run["source_verified"] is True)
            require(run["mode"] == mode and count(run["source_rows"]) == rows)
            require(run["node_id"] == "model.parity_check." + model.stem)
            uid = run["invocation_id"]
            require(isinstance(uid, str) and uid.strip() and uid not in seen)
            seen.add(uid)
            for name in ("manifest", "results", "log"):
                require(re.fullmatch("[0-9a-f]{64}", run["artifact_sha256"][name]))
        actual, reference = count(point["actual_rows"]), count(point["reference_rows"])
        require(type(point["schema_equal"]) is bool)
        if point["schema_equal"]:
            require(point["identity_valid"] is (True if data["identity"] else None))
            missing, extra = count(point["missing"]), count(point["extra"])
            require(actual - extra == reference - missing >= 0)
            diff = "row_diff" if missing or extra else None
        else:
            require(point["missing"] is point["extra"] is point["identity_valid"] is None)
            diff = "schema_diff"
        if point["id"] == "retry":
            if report["retry_changed"]:
                diff = diff or "retry_changed"
            else:
                require(actual == report["checkpoints"][i - 1]["actual_rows"])
        if first is None and diff:
            first, reason = point["id"], diff
    require(report["first_divergence"] == first and report["reason"] == reason)
    require(code == int(first is not None) and report["status"] == ("match", "mismatch")[code])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("report", "model", "case"):
        parser.add_argument(name, type=Path)
    parser.add_argument("exit_code", type=int, help="Observed exit of dataautopsy check")
    args = parser.parse_args()
    try:
        report = json.loads(args.report.read_bytes())
        verify(report, args.model, args.case.read_bytes(), args.exit_code)
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        print("Inconclusive. Check the report, original files and process exit.")
        return 2
    print("Consistent evidence for", report["status"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
