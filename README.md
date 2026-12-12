# DataAutopsy — dbt incremental model testing

[![Tests](https://github.com/GabrielCristian420/DataAutopsy/actions/workflows/test.yml/badge.svg)](https://github.com/GabrielCristian420/DataAutopsy/actions/workflows/test.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-126653)](LICENSE)

**Why does my dbt incremental model have missing rows after a successful run?**

DataAutopsy is a local CLI and agent skill for comparing a dbt incremental model with a full refresh. Replay synthetic batches on DuckDB to catch an incorrect `unique_key`, late-arriving data skipped by a timestamp filter, or a retry that changes the table.

[Try the interactive example](https://gabrielcristian420.github.io/DataAutopsy/) · [Run locally](#try-it-locally) · [Agent skill](#use-the-agent-skill) · [Write a case](docs/checks.md) · [Compatibility](#supported-scope)

[![Two passing unit tests. Order 101 disappears when a second order uses the same customer key. Switching to order_id retains both.](docs/demo/orders.gif)](docs/demo/orders.mp4)

[Watch the 30-second recording](docs/demo/orders.mp4) · [Read the transcript](docs/demo/README.md)

## Two passing unit tests. One missing order.

Customer 7 places order 101, then order 102. We want **one row per order**. Both models pass a [native dbt unit test](examples/dbt/proof.py) for the new row. Only one keeps the first order.

| Key for `delete+insert` | After batch 1 | After batch 2 | Full refresh | Retry |
|---|---|---|---|---|
| [`customer_id`](examples/dbt/models/by_customer.sql) | 101 | **102** | 101, 102 | Still missing 101 |
| [`order_id`](examples/dbt/models/by_order.sql) | 101 | 101, 102 | 101, 102 | Match |

Using the customer as the key deletes their earlier purchase before inserting the new one. The [dbt incremental unit test](https://docs.getdbt.com/docs/build/unit-tests#unit-testing-incremental-models) checks the rows proposed for insertion. DataAutopsy checks the stored table.

## Try it locally

Install [uv](https://docs.astral.sh/uv/). No warehouse credentials or AI service required. If you already have the repository, start at `uv sync` in its root.

```sh
git clone https://github.com/GabrielCristian420/DataAutopsy.git
cd DataAutopsy
uv sync --locked --python 3.13
uv run --locked python examples/dbt/proof.py
```

The proof succeeds when both unit tests pass and it reproduces the lost order. To see the first failing batch, run the checker separately. **Expect exit 1** for this example. Use a fresh output directory for each run.

```sh
uv run --locked dataautopsy check --model examples/dbt/models/by_customer.sql --configured-key customer_id --case examples/dbt/cases/orders.json --out runs/wrong
```

```text
    b1   incremental     1   rebuild     1   missing 0   extra 0
    b2   incremental     1   rebuild     2   missing 1   extra 0
 retry   incremental     1   rebuild     2   missing 1   extra 0
mismatch / row_diff at b2   runs/wrong/result.json
```

Run the corrected model on the same input. Expect exit 0.

```sh
uv run --locked dataautopsy check --model examples/dbt/models/by_order.sql --configured-key order_id --case examples/dbt/cases/orders.json --out runs/right
```

Read `summary.md` for counts or `result.json` for input hashes and execution evidence. The separate proof reads the synthetic rows to identify order 101. For a larger failing fixture, [reduce six rows to two](docs/checks.md#reduce-a-failure) with `--minimize`.

## Use the agent skill

The [dbt-incremental-parity skill](.agents/skills/dbt-incremental-parity/SKILL.md) helps an agent choose a counterexample, run the CLI and check the report. After setup, open the repository root in an agent that supports `.agents/skills`. Try this prompt.

> Use $dbt-incremental-parity to check `examples/dbt/models/by_customer.sql` with `examples/dbt/cases/orders.json`. Every order must survive. Show the first divergence and compare the same case with `by_order.sql`. Leave both reports locally.

Expect a discrepancy at batch 2, a stable but incorrect retry, and a match with the order key.

To install the [skill from skills.sh](https://www.skills.sh/gabrielcristian420/dataautopsy/dbt-incremental-parity) for Codex, run these commands in the destination project. The Python CLI runs the checks. The skills CLI installs the agent instructions and report verifier.

```sh
uv tool install --python 3.13 git+https://github.com/GabrielCristian420/DataAutopsy.git
npx skills@1.10.1 add GabrielCristian420/DataAutopsy --skill dbt-incremental-parity -a codex --copy
```

For a **local installation without Node.js**, run these commands from the DataAutopsy root instead. Replace the destination with an existing directory.

```sh
uv tool install --python 3.13 .
dataautopsy install-skill --project "/path/to/your-project"
```

The installer adds `.agents/skills/dbt-incremental-parity` and refuses to overwrite an existing copy. [Set up the agent, check discovery or use the skills CLI](docs/agent-setup.md#in-another-checkout).

## Which regression should I test?

| What you see | Smallest useful check |
|---|---|
| An older order disappears when the customer buys again | [Keep the data fixed and compare two keys](#two-passing-unit-tests-one-missing-order) |
| A late event never appears after a successful run | [Deliver event 11 after 12 and compare event time with arrival order](docs/checks.md#late-events) |
| A row has the same ingestion timestamp as the previous batch | [Replay a tied watermark with a real model](docs/field-validation.md) |
| Running the same model twice changes the result | [Check the no-input retry separately from full-refresh parity](docs/checks.md#reading-evidence) |

## How fast is a check?

Two batches plus a retry require six real dbt runs. DataAutopsy loads dbt once per check and runs those commands sequentially in a dedicated process. Each run gets its own artifacts. Every full refresh still starts from an empty target in a separate database.

To compare wall time and confirm the same row counts with a fresh process for every run, use the [paired test](tests_dbt/test_replay.py). Startup time depends on CPU, disk and available memory. On a constrained machine a check can still take minutes.

```sh
uv run --locked python -m unittest discover -s tests_dbt -p test_replay.py -v
```

## What gets checked

1. Append each batch once. Build a separate reference database from every row received so far.
2. Verify the selected dbt model, write operation and source contents on both sides.
3. Compare ordered schemas and both directions of `EXCEPT ALL`. Duplicates count. Retry without adding rows.

| Exit | Verdict | Meaning |
|---|---|---|
| 0 | `match` | Equal at every checkpoint, stable retry |
| 1 | `mismatch` | Rows, schema or retry behavior differ |
| 2 | `inconclusive` | Unsupported inputs, invalid identity or missing evidence |

Require a fresh report alongside the exit code. Both paths can agree on the wrong business logic. Keep your domain assertions.

## Supported scope

Use **trusted standalone SQL** with one dbt source and append-only synthetic inputs. The checker accepts simple SELECTs and nonrecursive CTE chains with explicit `delete+insert` or `append` configuration. [Try a keyless append model](docs/checks.md#append-and-ctes).

The runner creates a local project with Python 3.13, dbt Core 1.10.15, dbt-duckdb 1.10.1 and DuckDB 1.4.4. It does **not** sandbox SQL. Keep untrusted code, real records and warehouse credentials out of the check.

We [replayed two public SQL files unchanged](docs/field-validation.md) with synthetic data. A tied ingestion value left one row missing. Two other projects required unsupported dependencies and stopped before execution.

See [model limits](docs/checks.md#model-v1) and [late events](docs/checks.md#late-events). For the original GH Archive recovery experiment, see the [archive guide](ARCHIVE.md) and [historical run](REFERENCE.md).

[Contributing](CONTRIBUTING.md) · [MIT license](LICENSE)
