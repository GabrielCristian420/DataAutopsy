# Using the dbt incremental parity skill

The [skill](../.agents/skills/dbt-incremental-parity/SKILL.md) helps an agent decide which synthetic data will exercise a suspected defect. The same checker runs from a terminal or CI.

## In this checkout

1. Run `uv sync --locked --python 3.13` and `uv run --locked dataautopsy check --help`.
2. Open the repository root in an agent that supports project skills under `.agents/skills`. Reload project skills if needed. Confirm `dbt-incremental-parity` appears in the host's available skills.
3. Try the [two-purchase prompt](../README.md#use-the-agent-skill). Check the fresh reports yourself before relying on the verdict.

## In another checkout

Install the CLI in a dedicated Python 3.13 environment using `uv tool install --python 3.13 /path/to/DataAutopsy`. Check that `dataautopsy check --help` is on the terminal PATH available to your agent. Copy the complete [skill directory](../.agents/skills/dbt-incremental-parity) into `.agents/skills/` in the consuming project. Keep its references and the [license](../LICENSE). Use your own trusted, supported model and invented records.

## Behavior to check

| Prompt or situation | Expected action |
|---|---|
| “We retain each order. Compare both keys on the same case.” | Reuse the same input hash. Show a discrepancy by customer and agreement by order. |
| “I don't know if we keep order history or just the latest order.” | Clarify what should survive before executing. |
| “This intentionally skips old events.” | Establish the expected comparison window before declaring a bug. |
| “Format this SQL.” | Leave the checker idle. |
| Missing executable, stale report or nonzero exit without evidence | Explain why no verdict is available. |
| Untrusted model, external hook or unsupported warehouse | Stop before execution. |

Treat this as a manual evaluation checklist. Host discovery and prompt routing can vary. A green CLI test does not certify the behavior of a particular coding agent.
