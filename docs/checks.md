# Writing a regression case

Start with [two purchases](../examples/dbt/cases/orders.json). State what one output row represents and which source changes a rebuild must preserve. If the design deliberately ignores older events, use a different expectation or narrow the fixture to the supported time window.

## Case v1

The input is one UTF-8 JSON object. Unknown fields, duplicate object keys and implicit value conversions are rejected.

| Field | How to choose it |
|---|---|
| `version` and `contract` | Use integer 1 and `full_refresh_equivalence`. |
| `id` | A short, non-sensitive case name. |
| `source.name`, `source.table` | Match the two strings in the model's single `source()` call. |
| `source.columns` | In order, declare each name and one of INTEGER, BIGINT, BOOLEAN or VARCHAR. Cells may be null. |
| `identity` | Output columns forming the unique, non-null business identity. Use `[]` to compare duplicates without requiring uniqueness. |
| `batches` | An ordered array of 2–8 nonempty objects, each with a unique `id` and `rows`. Each row is an array in source column order. The runner adds `retry` automatically. |

Identifiers begin with a lowercase ASCII letter, followed by lowercase letters, digits or underscores, up to 63 characters. A source column may also start with one underscore before the first letter, as in `_ingested_at`. The limit is 64 columns, four identity columns, 10,000 rows and 2 MiB of JSON. Preserve arrival order. Repeating an input row in a new batch is a new delivery.

## Model v1

See [by_order.sql](../examples/dbt/models/by_order.sql). Use an inline literal configuration with `materialized='incremental'`. Specify `incremental_strategy='delete+insert'` with one `unique_key`, or use `append` as shown below. The CLI's `--configured-key` must match the file and cannot change it. Select from a single declared source. Simple projections and a conditional incremental filter with `this` are supported. Output types are restricted to the same four types as the inputs.

Models that depend on joins, project macros, hooks, external files, inherited configuration, `ref()` or arbitrary Jinja need another testing approach. The checker copies the SQL unchanged into a new local project, so verify that the standalone configuration describes the behavior you want to test. The scope validator deliberately accepts a narrow SQL grammar. Only use reviewed code.

For JSON text in a VARCHAR column, `payload->>'name' as name` extracts one literal field. Dynamic paths and nested selectors are outside the supported grammar. See [the field examples](field-validation.md).

## Append and CTEs

[append_orders.sql](../examples/dbt/models/append_orders.sql) chains two nonrecursive CTEs, filters on arrival and omits the key. Use `--configured-key none` for this case. Each CTE can select from the source or a previously defined CTE. Recursive references, joins and additional source calls are unsupported.

```sh
uv run --locked dataautopsy check --model examples/dbt/models/append_orders.sql --configured-key none --case examples/dbt/cases/orders.json --out runs/append
```

Expect 1, 2 and 2 rows. If an append model declares a key, pass its actual name. The name `none` is reserved for keyless append. Append does not deduplicate on that key. The [duplicate regression](../tests_dbt/test_replay.py) changes `>` to `>=` and uses `identity: []` to count repeated rows. With that filter the retry appends another copy of the latest order.

## Late events

Events at times 10 and 12 arrive first. The next batch brings events at 11 and 13. Filtering strictly above the maximum event time misses the event at 11. Under this case's monotonic ingestion sequence, filtering on arrival recovers all four records.

```sh
uv run --locked dataautopsy check --model examples/dbt/models/by_event_time.sql --configured-key event_id --case examples/dbt/cases/events.json --out runs/late
uv run --locked dataautopsy check --model examples/dbt/models/by_arrival.sql --configured-key event_id --case examples/dbt/cases/events.json --out runs/arrival
```

Run each separately. The former should exit 1 and the latter 0. The sample assumes append-only events and a strictly increasing arrival number.

## Reduce a failure

The [noisy orders case](../examples/dbt/cases/orders_noise.json) contains six purchases in two batches. Only two purchases share a customer. Start a bounded search with the failing model.

```sh
uv run --locked dataautopsy check --model examples/dbt/models/by_customer.sql --configured-key customer_id --case examples/dbt/cases/orders_noise.json --out runs/reduce --minimize --max-attempts 2
```

Expect exit 1. The original verdict, counts and hashes still refer to the six-row input. Check `result.json` for `minimization.status`. Only `verified` produces `minimized-case.json`. **This file contains source values.** Use invented records only. The original files stay untouched.

The search needs a missing output row with a valid declared identity at the first differing checkpoint. It tries the group sharing that row's configured key, then individual row removals while preserving nonempty batches and arrival order. It retains the same missing row, first divergence, retry behavior and whether that row remains missing on retry. One attempt is reserved for a fresh confirmation. The budget counts extra comparisons, each up to a full replay. The default is 12. A budget of 1 cannot test and confirm a reduction.

Replay the smaller case against both models in new directories. Run each separately.

```sh
uv run --locked dataautopsy check --model examples/dbt/models/by_customer.sql --configured-key customer_id --case runs/reduce/minimized-case.json --out runs/replay
uv run --locked dataautopsy check --model examples/dbt/models/by_order.sql --configured-key order_id --case runs/reduce/minimized-case.json --out runs/control
```

For this example the expected result is a missing order at `b2`, then a passing control. One row per batch is the smallest legal input for these two batches. In general the search is bounded and may miss a smaller case. If the check is inconclusive, the evidence changes, or the budget runs out without confirmation, keep the original fixture.

## Reading evidence

For n batches the checker runs dbt 2 × (n + 1) times. Each checkpoint captures two invocation IDs. The first call creates the table, later calls update it, and every comparison uses a fresh full refresh. At the final checkpoint the incremental source remains unchanged. The checker also compares the previous incremental result with the retry.

One worker loads dbt for the check and its optional reduction trials. It releases DuckDB connections after each invocation. The parent verifies the source, target, manifest, run results and adapter log independently. Use `--fresh-process` to start a new interpreter for every invocation when investigating state or timing differences. Both modes use the same per-invocation timeout and disable partial parsing.

- `first_divergence` is the first checkpoint with a difference. `retry_changed=false` can coexist with a mismatch.
- `missing` counts occurrences present only in the reference. `extra` counts the opposite direction. A changed value can contribute to both counts. If ordered schemas differ the row differences are null.
- `identity_valid=null` means the identity was not assessed. A declared identity that is missing, duplicated or null in an otherwise comparable table makes the verdict inconclusive.
- `operation_verified` reflects evidence from the adapter log, run results, manifest and target presence. New adapter versions may change this evidence. Treat an unrecognized write as inconclusive.
- Each result includes versions, model and case hashes, and per-invocation artifact digests. Raw logs and database files live only in temporary storage. Identifiers and local output paths may still appear in the terminal or summaries.

Use an unused output path. A missing `result.json` is never a successful comparison. Raise `--timeout-s` from the default 180 up to 900 per dbt invocation on a slow machine. Do not mask a timeout as a mismatch. See the [CLI tests](../tests_dbt/test_cli.py) for subprocess handling.
