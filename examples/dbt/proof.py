# /// script
# requires-python = ">=3.13,<3.14"
# dependencies = ["dbt-core==1.10.15", "dbt-duckdb==1.10.1", "duckdb==1.4.4"]
# ///
"""Run with uv run proof.py. Synthetic data only. Zero means the experiment behaved as expected."""
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import duckdb

def check(ok, reason):
    if not ok:
        raise RuntimeError(reason)

models = {"by_customer": "customer_id", "by_order": "order_id"}
query = """{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='KEY') }}
select order_id, customer_id, arrival from {{ source('fixture', 'sales') }}
{% if is_incremental() %}
where arrival > (select max(arrival) from {{ this }})
{% endif %}
"""
schema = """version: 2
sources:
  - name: fixture
    schema: main
    tables:
      - name: sales
unit_tests:
"""
test = """  - name: delta_MODEL
    model: MODEL
    overrides:
      macros:
        is_incremental: true
    given:
      - input: source('fixture', 'sales')
        rows:
          - {order_id: 101, customer_id: 7, arrival: 1}
          - {order_id: 102, customer_id: 7, arrival: 2}
      - input: this
        rows:
          - {order_id: 101, customer_id: 7, arrival: 1}
    expect:
      rows:
        - {order_id: 102, customer_id: 7, arrival: 2}
"""

def run(folder, *args):
    # As in the checker, keep the caller's dbt project, target and logs out of the demo.
    keys = ("SYSTEMROOT", "WINDIR", "PATH", "PATHEXT", "COMSPEC")
    env = {key: os.environ[key] for key in keys if key in os.environ}
    env.update(HOME=str(folder), USERPROFILE=str(folder), TMPDIR=str(folder),
               TEMP=str(folder), TMP=str(folder), DBT_SEND_ANONYMOUS_USAGE_STATS="false",
               DBT_USE_COLORS="false", DO_NOT_TRACK="1", PYTHONIOENCODING="utf-8")
    subprocess.run(["dbt", "--quiet", *args, "--profiles-dir", ".", "--no-version-check"],
                   cwd=folder, env=env, check=True)
    records = json.loads((folder / "target/run_results.json").read_text(encoding="utf-8"))["results"]
    print(" ".join(args), [(r["unique_id"], r["status"]) for r in records], flush=True)
    want = "pass" if args[0] == "test" else "success"
    check(len(records) == 2 and all(r["status"] == want for r in records), "Missing or failed dbt result")
    if args[0] == "test":
        check(all(r["unique_id"].startswith("unit_test.") for r in records), "Unit tests did not run")

def snapshot(path):
    with duckdb.connect(str(path), read_only=True) as db:
        return {name: db.execute(f"select * from {name} order by order_id").fetchall() for name in models}

with TemporaryDirectory(prefix="dbt-order-proof-") as tmp:
    folder = Path(tmp)
    (folder / "models").mkdir()
    (folder / "dbt_project.yml").write_text("name: orders_proof\nversion: '1.0'\nconfig-version: 2\nprofile: orders_proof\n")
    (folder / "profiles.yml").write_text("""orders_proof:
  target: local
  outputs:
    local:
      type: duckdb
      path: lab.duckdb
      threads: 1
""")
    for model, key in models.items():
        (folder / "models" / (model + ".sql")).write_text(query.replace("KEY", key))
        schema += test.replace("MODEL", model)
    (folder / "models/schema.yml").write_text(schema)
    path = folder / "lab.duckdb"
    with duckdb.connect(str(path)) as db:
        db.execute("create table sales(order_id int, customer_id int, arrival int)")
        db.execute("insert into sales values (101,7,1)")
    run(folder, "run")
    check(all(rows == [(101,7,1)] for rows in snapshot(path).values()), "Bad seed state")
    with duckdb.connect(str(path)) as db:
        db.execute("insert into sales values (102,7,2)")
    run(folder, "test", "--select", "test_type:unit")
    run(folder, "run")
    incremental = snapshot(path)
    run(folder, "run", "--full-refresh")
    rebuilt = snapshot(path)
    print("Incremental", incremental)
    print("Full rebuild", rebuilt)
    check(all(rows == [(101,7,1),(102,7,2)] for rows in rebuilt.values()), "Unexpected rebuild")
    check(incremental["by_order"] == rebuilt["by_order"], "Control diverged")
    check(incremental["by_customer"] == [(102,7,2)], "Expected previous order to be dropped")
    print("Reproduced. Two passing unit tests. Order 101 disappeared only with customer_id as the key.")
