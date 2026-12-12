# DataAutopsy

[![Tests](https://github.com/GabrielCristian420/DataAutopsy/actions/workflows/test.yml/badge.svg)](https://github.com/GabrielCristian420/DataAutopsy/actions/workflows/test.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-126653)](LICENSE)

**Catch rows that disappear after an incremental dbt run.** Replay small, synthetic batches on DuckDB. Compare the table that actually got written with a full refresh after every batch, then try the same input again.

[Run the example](#try-it-locally) · [Write a case](docs/checks.md) · [Use the agent skill](#use-the-agent-skill) · [Contribute](CONTRIBUTING.md)

## Two passing unit tests. One missing order.

Customer 7 places order 101, then order 102. Both models select the right new row. Both pass a [native dbt unit test](examples/dbt/proof.py). But the table should retain **one row per order**, and the models use different keys for `delete+insert`.

| Key | After batch 1 | After batch 2 | After full refresh | Result |
|---|---|---|---|---|
| [`customer_id`](examples/dbt/models/by_customer.sql) | 101 | **102** | 101, 102 | Missing 101 |
| [`order_id`](examples/dbt/models/by_order.sql) | 101 | 101, 102 | 101, 102 | Match |

Using the customer as the key deletes their earlier purchase before inserting the new one. A retry stays wrong. The [dbt incremental unit test](https://docs.getdbt.com/docs/build/unit-tests#unit-testing-incremental-models) checks the rows proposed for insertion. DataAutopsy also checks the rows that survive.

## Try it locally

From a checkout with [uv](https://docs.astral.sh/uv/) installed, set up the pinned environment. The examples require no warehouse credentials or AI service.

```sh
uv sync --locked --python 3.13
uv run --locked dataautopsy check --model examples/dbt/models/by_customer.sql --configured-key customer_id --case examples/dbt/cases/orders.json --out runs/wrong
```

The first command that checks a model **should exit 1**. The report shows where the missing row first appears.

```text
    b1   incremental     1   rebuild     1   missing 0   extra 0
    b2   incremental     1   rebuild     2   missing 1   extra 0
 retry   incremental     1   rebuild     2   missing 1   extra 0
mismatch / row_diff at b2   runs/wrong/result.json
```

Now run the corrected model on the identical case. Expect exit 0.

```sh
uv run --locked dataautopsy check --model examples/dbt/models/by_order.sql --configured-key order_id --case examples/dbt/cases/orders.json --out runs/right
```

Open `summary.md` in either run directory. The companion `result.json` includes input hashes, dbt invocation IDs and counts. Use a new directory each time. Run `uv run --locked python examples/dbt/proof.py` to see both native unit tests and the synthetic order IDs directly.

## What gets checked

1. **Load** each batch exactly once into the incremental database. Create a separate reference database from every row received so far.
2. **Verify** dbt ran the selected model and the expected write operation. Check both source tables against the input before and after each run.
3. **Compare** ordered schemas and both directions of `EXCEPT ALL`. Duplicates count. Repeat without adding rows to detect retry drift.

| Exit | Verdict | Meaning |
|---|---|---|
| 0 | `match` | Equal at every checkpoint, stable retry |
| 1 | `mismatch` | Rows, schema or retry behavior differ |
| 2 | `inconclusive` | Unsupported inputs, invalid identity or missing execution evidence |

A check covers the supplied inputs on the pinned adapter. Both paths can agree on the wrong business logic. Keep your domain assertions.

## Use the agent skill

The repository includes [`dbt-incremental-parity`](.agents/skills/dbt-incremental-parity/SKILL.md) for assistants that read project skills. Open the checkout in a compatible coding agent after setup and try this request.

> Check `examples/dbt/models/by_customer.sql` with `examples/dbt/cases/orders.json`. We retain every order. Show the first divergence and compare the same case with `by_order.sql`. Leave both reports locally.

The skill guides case selection and checks the evidence. The CLI works independently. See [installation and behavior checks](docs/skill.md) for another project.

## Supported scope

This first version targets **trusted standalone SQL** using one dbt source, a single inline `delete+insert` key and append-only synthetic data. It runs a generated project with Python 3.13, dbt Core 1.10.15, dbt-duckdb 1.10.1 and DuckDB 1.4.4. No production profiles are required. The runner is not a sandbox. Never give it untrusted SQL or live records.

For a second failure mode, try the [late-event example](docs/checks.md#late-events). For the original GH Archive recovery experiment, see the [archive guide](ARCHIVE.md) and [historical reference run](REFERENCE.md).

[MIT license](LICENSE)
