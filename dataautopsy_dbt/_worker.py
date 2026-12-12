"""One private interpreter per check. Commands run sequentially, never in parallel."""

import contextlib
import gc
import json
import os
import sys
import tempfile


def main():
    with contextlib.redirect_stdout(sys.stderr):
        from dbt.cli.main import dbtRunner  # isort: split

        # Initialize dbt Core before loading the pinned adapter.
        from dbt.adapters.duckdb.connections import DuckDBConnectionManager

    for line in sys.stdin.buffer:
        root, args, home, temp = json.loads(line)
        os.chdir(root)
        os.environ.update(HOME=home, USERPROFILE=home, TMP=temp, TEMP=temp, TMPDIR=temp)
        tempfile.tempdir = None
        with contextlib.redirect_stdout(sys.stderr):
            success = dbtRunner().invoke(args).success
            # Release database locks before the parent independently reads the table.
            DuckDBConnectionManager.close_all_connections()
            gc.collect()
        if not success:
            return 1
        sys.stdout.buffer.write(b"ok\n")
        sys.stdout.buffer.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
