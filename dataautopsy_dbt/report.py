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
    if "minimization" in result:
        reduction = result["minimization"]
        rows.extend(["", f"Minimization · `{reduction['status']}`"])
        if reduction["attempts"] is not None:
            rows.append(f"Evaluations · {reduction['attempts']} of {reduction['max_attempts']}")
        if reduction["status"] == "verified":
            rows.append(
                f"Reduced {reduction['original_rows']} rows to {reduction['final_rows']}. "
                "Replay the synthetic input in `minimized-case.json`."
            )
    rows.extend(
        [
            "",
            "Scope is limited to these synthetic batches on dbt-duckdb.",
            "See `result.json` for input hashes and execution evidence.",
            "",
        ]
    )
    return "\n".join(rows)


def publish(out, result, minimized_case=None):
    # Exclusive reservation. result.json is the completion marker, written last.
    out.mkdir(parents=True, exist_ok=False)
    files = [("summary.md", summary(result))]
    if minimized_case is not None:
        files.append(
            ("minimized-case.json", json.dumps(minimized_case, separators=(",", ":")) + "\n")
        )
    files.append(("result.json", json.dumps(result, indent=2) + "\n"))
    for name, body in files:
        partial = out / (name + ".tmp")
        partial.write_text(body, encoding="utf-8", newline="\n")
        partial.replace(out / name)
