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

Identifiers begin with a lowercase ASCII letter, followed by lowercase letters, digits or underscores, up to 63 characters. The limit is 64 columns, four identity columns, 10,000 rows and 2 MiB of JSON. Preserve arrival order. Repeating an input row in a new batch is a new delivery.

## Model v1

See [by_order.sql](../examples/dbt/models/by_order.sql). Use an inline literal configuration with `materialized='incremental'`, `incremental_strategy='delete+insert'` and one `unique_key`. The CLI's `--configured-key` must match the file and cannot change it. Select from a single declared source. Simple projections and a conditional incremental filter with `this` are supported. Output types are restricted to the same four types as the inputs.

Models that depend on joins, project macros, hooks, external files, inherited configuration, `ref()` or arbitrary Jinja need another testing approach. The checker copies the SQL unchanged into a new local project, so verify that the standalone configuration describes the behavior you want to test. The scope validator deliberately accepts a narrow SQL grammar. Only use reviewed code.

## Late events

Events at times 10 and 12 arrive first. The next batch brings events at 11 and 13. Filtering strictly above the maximum event time misses the event at 11. Under this case's monotonic ingestion sequence, filtering on arrival recovers all four records.

```sh
uv run --locked dataautopsy check --model examples/dbt/models/by_event_time.sql --configured-key event_id --case examples/dbt/cases/events.json --out runs/late
uv run --locked dataautopsy check --model examples/dbt/models/by_arrival.sql --configured-key event_id --case examples/dbt/cases/events.json --out runs/arrival
```

Run each separately. The former should exit 1 and the latter 0. The sample assumes append-only events and a strictly increasing arrival number.

## Reading evidence

For n batches the checker runs dbt 2 × (n + 1) times. Each checkpoint captures two invocation IDs. The first call creates the table, later calls update it, and every comparison uses a fresh full refresh. At the final checkpoint the incremental source remains unchanged. The checker also compares the previous incremental result with the retry.

- `first_divergence` is the first checkpoint with a difference. `retry_changed=false` can coexist with a mismatch.
- `missing` counts occurrences present only in the reference. `extra` counts the opposite direction. A changed value can contribute to both counts. If ordered schemas differ the row differences are null.
- `identity_valid=null` means the identity was not assessed. A declared identity that is missing, duplicated or null in an otherwise comparable table makes the verdict inconclusive.
- `operation_verified` reflects evidence from the adapter log, run results, manifest and target presence. New adapter versions may change this evidence. Treat an unrecognized write as inconclusive.
- Each result includes versions, model and case hashes, and per-invocation artifact digests. Raw logs and database files live only in temporary storage. Identifiers and local output paths may still appear in the terminal or summaries.

Use an unused output path. A missing `result.json` is never a successful comparison. Raise `--timeout-s` from the default 180 up to 900 per dbt invocation on a slow machine. Do not mask a timeout as a mismatch. See the [CLI tests](../tests_dbt/test_cli.py) for subprocess handling.
