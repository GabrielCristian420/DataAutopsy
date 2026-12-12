"""Command-line entry point. Check one model without reading project credentials."""

import argparse
import sys
from importlib.metadata import version
from pathlib import Path

from .report import publish


def _timeout(value):
    seconds = int(value)
    if not 1 <= seconds <= 900:
        raise argparse.ArgumentTypeError("expected 1 to 900 seconds")
    return seconds


def main(argv=None):
    cli = argparse.ArgumentParser(prog="dataautopsy", description=__doc__, allow_abbrev=False)
    cli.add_argument("--version", action="version", version=version("dataautopsy-dbt"))
    sub = cli.add_subparsers(required=True)
    check = sub.add_parser(
        "check",
        allow_abbrev=False,
        help="Compare final rows at each batch and on a no-input retry.",
        description="Use a trusted, standalone dbt-duckdb model and synthetic case.",
    )
    check.add_argument(
        "--model", type=Path, required=True, help="Local SQL file with inline config"
    )
    check.add_argument(
        "--configured-key", required=True, help="Expected dbt unique_key, never an override"
    )
    check.add_argument("--case", type=Path, required=True, help="Version 1 synthetic batch JSON")
    check.add_argument(
        "--out", type=Path, required=True, help="New directory for result.json and summary.md"
    )
    check.add_argument(
        "--timeout-s", type=_timeout, default=180, help="Per dbt process, default 180"
    )
    args = cli.parse_args(argv)
    out = args.out.absolute()
    if (
        out.exists()
        or any(p.is_symlink() for p in (out, *out.parents))
        or any(out == p.absolute() or out in p.absolute().parents for p in (args.model, args.case))
    ):
        print("inconclusive / output_conflict  Choose a new output directory.", file=sys.stderr)
        return 2
    try:
        from .runner import check as run_check

        result = run_check(args.model, args.case, args.configured_key, args.timeout_s)
    except ImportError:
        print("inconclusive / dependency  Install the pinned environment.", file=sys.stderr)
        return 2
    except Exception as exc:
        # Keep raw database errors, input values and environment details out of shared logs.
        print(f"inconclusive / internal_error ({type(exc).__name__})", file=sys.stderr)
        return 2
    try:
        publish(out, result)
    except OSError:
        print("inconclusive / output_conflict  Cannot publish this run.", file=sys.stderr)
        return 2
    for step in result["checkpoints"]:
        print(
            f"{step['id']:>6}   incremental {step['actual_rows']:>5}   rebuild {step['reference_rows']:>5}"
            f"   missing {step['missing']}   extra {step['extra']}"
        )
    where = result["failed_at"] or result["first_divergence"]
    detail = f" at {where}" if where else ""
    print(f"{result['status']} / {result['reason']}{detail}   {args.out / 'result.json'}")
    return result["exit_code"]


if __name__ == "__main__":
    raise SystemExit(main())
