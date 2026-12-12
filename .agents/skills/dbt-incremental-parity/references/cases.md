# Synthetic input contract

Start with [orders.json](orders.json). Use UTF-8 JSON with version 1 and `contract` set to `full_refresh_equivalence` only if that rule holds. Each batch appends source rows exactly once. The checker adds its own no-input retry.

- The source name and table must match the single `source()` call. Declare the input columns in row order. Supported types are INTEGER, BIGINT, VARCHAR and BOOLEAN. Cells may be null. Supply typed values without coercion.
- `identity` lists up to four output columns defining a unique, non-null business identity. Use an empty array for bag comparison without an identity assertion. The CLI key is the SQL configuration, which may be different.
- Use 2–8 nonempty batches with unique IDs. Reserve `retry`. Allow at most 2 MiB, 10,000 rows and 64 columns. Use lowercase identifiers beginning with a letter, at most 63 letters, digits or underscores. Source column names can have one leading underscore. A VARCHAR containing JSON may be projected as `payload->>'name' as name`.
- Use one trusted standalone SQL model with one source and an explicit `delete+insert` or `append` strategy. A key is required for `delete+insert`. Pass `--configured-key none` for keyless append. A declared key alone cannot prevent an append from duplicating rows.
- Simple projections, nonrecursive CTE chains and one conditional incremental filter are supported. Macros, hooks, project inheritance, joins and remote relations require a different test.

For repeated purchases, use the same customer in both batches but distinct orders. For a late record, include an ordinary new record alongside it. Confirm the control should survive too. Compare exact rows including duplicate counts. A result can agree across runs and still violate a business rule both paths share.

## Reducing a failure

Only use synthetic fixtures you can save locally. The optional minimized file includes actual input values. Add `--minimize --max-attempts 2` for a short search with one candidate and one fresh confirmation. A larger budget allows additional attempts. Each attempt can cost a complete comparison.

The original verdict and hashes still describe the original case. Use `minimized-case.json` only when `minimization.status` is `verified`. Run it again without minimization. Confirm the same first failing batch, missing row and retry behavior. Replay the smaller case against the passing control if available. Preserve the original case and avoid claiming global minimality.
