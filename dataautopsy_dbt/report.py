"""Write only the bounded, aggregate view of a completed check."""

import json


def summary(result):
    fields = ("id", "actual_rows", "reference_rows", "missing", "extra")
    rows = [
        f"# DataAutopsy · {result['status']}",
        "",
        f"Model `{result['model']}`  ",
        f"Configured key `{result['configured_key']}`  ",
        f"Case `{result['case_id']}` · full refresh equivalence",
        "",
        "| Checkpoint | Incremental | Rebuild | Missing | Extra |",
        "|---|---:|---:|---:|---:|",
    ]
    for step in result["checkpoints"]:
        values = [str(step[k]) if step[k] is not None else "—" for k in fields]
        rows.append("| " + " | ".join(values) + " |")
    retry = {True: "changed", False: "stable", None: "unverified"}[result["retry_changed"]]
    rows.extend(
        [
            "",
            f"First divergence · {result['first_divergence'] or 'none observed'}  ",
            f"No-input retry · {retry}  ",
            f"Reason · `{result['reason']}`",
        ]
    )
    if result["failed_at"]:
        rows.append(f"Stopped at `{result['failed_at']}`.")
    rows.extend(
        [
            "",
            "Scope is limited to these synthetic batches on dbt-duckdb.",
            "See `result.json` for input hashes and execution evidence.",
            "",
        ]
    )
    return "\n".join(rows)


def publish(out, result):
    # Exclusive reservation. result.json is the completion marker, written last.
    out.mkdir(parents=True, exist_ok=False)
    for name, body in (
        ("summary.md", summary(result)),
        ("result.json", json.dumps(result, indent=2) + "\n"),
    ):
        partial = out / (name + ".tmp")
        partial.write_text(body, encoding="utf-8")
        partial.replace(out / name)
