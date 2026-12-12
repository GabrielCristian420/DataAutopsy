# Synthetic input contract

Start with [orders.json](orders.json). Use UTF-8 JSON with version 1 and `contract` set to `full_refresh_equivalence` only if that rule holds. Each batch appends source rows exactly once. The checker adds its own no-input retry.

- The source name and table must match the single `source()` call. Declare the input columns in row order. Supported types are INTEGER, BIGINT, VARCHAR and BOOLEAN. Cells may be null. Supply typed values without coercion.
- `identity` lists up to four output columns defining a unique, non-null business identity. Use an empty array for bag comparison without an identity assertion. The CLI key is the SQL configuration, which may be different.
- Use 2–8 nonempty batches with unique IDs. Reserve `retry`. Keep the case below 2 MiB, 10,000 rows and 64 columns. Use lowercase identifiers beginning with a letter, at most 63 letters, digits or underscores.
- Use one trusted standalone SQL SELECT with inline incremental `delete+insert` config, one key and one source. Simple projections and a conditional incremental filter are supported. The parser deliberately rejects general SQL and Jinja. Macros, hooks, project inheritance, joins and remote relations require a different test.

For repeated purchases, use the same customer in both batches but distinct orders. For a late record, include an ordinary new record alongside it. Confirm the control should survive too. Compare exact rows including duplicate counts. A result can agree across runs and still violate a business rule both paths share.
