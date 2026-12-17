"""Command-line entry point. Check one model without reading project credentials."""

import argparse
import sys
from importlib.metadata import version
from pathlib import Path

from .report import publish


def _display_path(path):
    text = str(path)
    encoding = getattr(sys.stdout, "encoding", None)
    if encoding:
        try:
            text.encode(encoding)
        except UnicodeEncodeError:
            return ascii(text)
    return text


def _timeout(value):
    seconds = int(value)
    if not 1 <= seconds <= 900:
        raise argparse.ArgumentTypeError("expected 1 to 900 seconds")
    return seconds


def _attempts(value):
    count = int(value)
    if not 1 <= count <= 100:
        raise argparse.ArgumentTypeError("expected 1 to 100 attempts")
    return count


def main(argv=None):
    cli = argparse.ArgumentParser(prog="dataautopsy", description=__doc__, allow_abbrev=False)
    cli.add_argument("--version", action="version", version=version("dataautopsy-dbt"))
    sub = cli.add_subparsers(dest="command", required=True)
    skill = sub.add_parser(
        "install-skill",
        allow_abbrev=False,
        help="Add the project skill to .agents/skills without overwriting existing files.",
    )
    skill.add_argument("--project", type=Path, required=True, help="Existing project directory")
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
        "--configured-key",
        required=True,
        help="Expected dbt unique_key. Use none for keyless append.",
    )
    check.add_argument("--case", type=Path, required=True, help="Version 1 synthetic batch JSON")
    check.add_argument(
        "--out", type=Path, required=True, help="New directory for result.json and summary.md"
    )
    check.add_argument(
        "--timeout-s", type=_timeout, default=180, help="Per dbt process, default 180"
    )
    check.add_argument(
        "--fresh-process",
        action="store_true",
        help="Start a new Python interpreter for each dbt run",
    )
    check.add_argument(
        "--minimize", action="store_true", help="Try to reduce a failing synthetic case"
    )
    check.add_argument(
        "--max-attempts",
        type=_attempts,
        default=12,
        help="Maximum reduction evaluations, including final replay (default 12)",
    )
    args = cli.parse_args(argv)
    if args.command == "install-skill":
        from .install import install

        try:
            target = install(args.project)
        except FileExistsError:
            print(
                "Installation conflict. Inspect the existing .agents/skills path.", file=sys.stderr
            )
            return 2
        except OSError:
            print(
                "Cannot install. Check the project path, permissions and package.", file=sys.stderr
            )
            return 2
        print(f"Installed {_display_path(target)}. Open a new agent session in the project.")
        return 0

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
        from .runner import check_minimized

        minimized = None
        progress = sys.stderr.write if sys.stderr.isatty() else None
        if progress:
            progress("Starting check...\n")
            sys.stderr.flush()
        if args.minimize:
            result, minimized = check_minimized(
                args.model,
                args.case,
                args.configured_key,
                args.timeout_s,
                args.max_attempts,
                progress=progress,
                fresh_process=args.fresh_process,
            )
        else:
            result = run_check(
                args.model,
                args.case,
                args.configured_key,
                args.timeout_s,
                progress=progress,
                fresh_process=args.fresh_process,
            )
    except ImportError:
        print("inconclusive / dependency  Install the pinned environment.", file=sys.stderr)
        return 2
    except Exception as exc:
        # Keep raw database errors, input values and environment details out of shared logs.
        print(f"inconclusive / internal_error ({type(exc).__name__})", file=sys.stderr)
        return 2
    try:
        publish(out, result, minimized)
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
    print(f"{result['status']} / {result['reason']}{detail}   {_display_path(args.out / 'result.json')}")
    if args.minimize:
        info = result["minimization"]
        if minimized is not None:
            print(
                f"verified reduction   {info['original_rows']} -> {info['final_rows']} rows   "
                f"{_display_path(args.out / 'minimized-case.json')}"
            )
        else:
            print(f"minimization / {info['status']}   original verdict retained")
    return result["exit_code"]


if __name__ == "__main__":
    raise SystemExit(main())
