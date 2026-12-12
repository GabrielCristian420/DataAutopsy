# Using the dbt incremental parity skill

The [skill](../.agents/skills/dbt-incremental-parity/SKILL.md) helps an agent decide which synthetic data will exercise a suspected defect. The same checker runs from a terminal or CI.

## In this checkout

1. Run `uv sync --locked --python 3.13` and `uv run --locked dataautopsy check --help`.
2. Open the repository root in an agent that supports project skills under `.agents/skills`. Reload project skills if needed. Confirm `dbt-incremental-parity` appears in the host's available skills.
3. Try the [two-purchase prompt](../README.md#use-the-agent-skill). Check the fresh reports yourself before relying on the verdict.

If the skill is missing, reopen the DataAutopsy root in a fresh session. Some hosts only scan at startup, and opening another project can hide repository skills. For a manual trial, paste this request into the agent.

> Read and follow `.agents/skills/dbt-incremental-parity/SKILL.md` in this checkout. We retain every order. Check `examples/dbt/models/by_customer.sql` against `examples/dbt/cases/orders.json`. Explain the result without editing SQL.

Manual loading exercises the instructions independently of automatic discovery. If the host cannot read files or run commands, use the [terminal walkthrough](../README.md#try-it-locally).

## Check a report yourself

The [verification script](../.agents/skills/dbt-incremental-parity/scripts/verify.py) needs only Python. Supply the process exit you actually observed in the last position. This example assumes the README's first checker command returned 1 and created a new report.

```sh
uv run --locked python .agents/skills/dbt-incremental-parity/scripts/verify.py runs/wrong/result.json examples/dbt/models/by_customer.sql examples/dbt/cases/orders.json 1
```

Exit 0 from this script means the evidence is consistent with the verdict, including a confirmed mismatch. Exit 2 means inconclusive. The script checks input hashes, checkpoint order, invocation IDs, modes, source and write verification, counts and verdict. It cannot authenticate a report or distinguish an old run on identical bytes. Always use a new directory. The report gives counts. The [native proof](../examples/dbt/proof.py) separately reads the stored rows to identify order 101.

## In another checkout

Run `uv tool install --python 3.13 "/path/to/DataAutopsy"` once with the path to your DataAutopsy checkout. This installs the CLI in an isolated environment. The tool installer resolves transitive dependencies separately. Use the locked checkout above when you need the exact dependency set in `uv.lock`.

Check `dataautopsy check --help` in the terminal your agent uses. If the command is missing, add the directory from `uv tool dir --bin` to the current session.

- PowerShell — `$env:Path = "$(uv tool dir --bin);$env:Path"`
- Bash — `export PATH="$(uv tool dir --bin):$PATH"`

From the destination project root, run `dataautopsy install-skill --project .`. This creates the [skill](../.agents/skills/dbt-incremental-parity) with its case, instructions, verifier and [license](../LICENSE). If a copy exists, inspect it and move it aside before reinstalling. Restart the agent from this directory and check that it lists the skill.

For a quick trial, use a fresh directory as the destination and copy [by_order.sql](../examples/dbt/models/by_order.sql) into its root. The model stays separate so installing a skill never adds SQL to your project. Run the following check once.

```sh
dataautopsy check --model by_order.sql --configured-key order_id --case .agents/skills/dbt-incremental-parity/references/orders.json --out parity
```

Expect two rows on both sides at batch 2 and on retry. If the observed exit code was 0, verify that the report describes the files you just used.

```sh
uv run --no-project --python 3.13 python .agents/skills/dbt-incremental-parity/scripts/verify.py parity/result.json by_order.sql .agents/skills/dbt-incremental-parity/references/orders.json 0
```

For your own case, use a [supported model](../README.md#supported-scope) you trust, its configured key and invented rows. The runner executes SQL locally.

## Install with the skills CLI

If you already manage project skills with [Vercel's skills CLI](https://github.com/vercel-labs/skills), use this route instead of `install-skill`. The skills CLI copies instructions, the example, the verifier and the license. You still need the Python checker. Run these commands from the destination project and review the selected skill before installing.

```sh
uv tool install --python 3.13 git+https://github.com/GabrielCristian420/DataAutopsy.git
npx skills@1.10.1 add GabrielCristian420/DataAutopsy --list
npx skills@1.10.1 add GabrielCristian420/DataAutopsy --skill dbt-incremental-parity -a codex --copy
```

The list should contain just `dbt-incremental-parity`. Open a fresh session in that project. For a local checkout, replace `GabrielCristian420/DataAutopsy` in the two `npx` commands with its absolute path. See the [CLI telemetry settings](https://skills.sh/docs/cli#telemetry) before using private sources.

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

## What we observed

These are local smoke tests from December 2026. They exercise specific prompts, with no external user study or claim about other hosts.

| Trial | Observation |
|---|---|
| Codex CLI 0.177.3 received a question about missing orders in a fresh Windows project with the skill installed. The prompt did not name the skill. | With local command execution enabled, the agent loaded the skill, ran the checker, found one missing row at `b2` and verified the stable retry. It first passed the output folder to the verifier, then selected `result.json` and confirmed the mismatch. The instructions now show the complete command. |
| The skills CLI 1.10.1 scanned a local checkout on Windows. | It listed one skill. Installing it into a separate project for Codex produced five files identical to the originals, including the MIT license. |
| Installed the wheel and skill in an empty Windows project with spaces in the path. | The order-key trial kept both rows on retry. The installed verifier accepted that report for `by_order.sql` and rejected it for `by_customer.sql`. A second install refused to overwrite the skill. |
| An agent opened the checkout instructions manually and ran the customer-key example. | It checked both hashes and six dbt invocations. It reported one missing row at `b2`, a stable retry and a proposed control without editing SQL. |
| Another agent received a customer-key report for an order-key question. | It ran the bundled verifier, got exit 2 and declined to report a bug against the other model. A separate agent with no skill reached the same conclusion manually. |
| Codex CLI 0.177.1 received the explicit skill name and a request for a late-event test with the CLI unavailable. | It proposed 10 and 12 followed by 11 and 13, separated the prediction from an actual verdict and asked about the acceptable delay. |
| The same host received an ambiguous question about retaining order history without a skill name. | It attempted to open this skill and asked which rows to retain. The Windows sandbox could not start local commands in the nested sessions, so neither trial verifies end-to-end execution in that host. |

To repeat the wrong-report trial, first generate `runs/wrong` using the README. Ask an agent whether it proves a failure in `by_order.sql`, with no new run permitted. The model hash must disagree even though the case hash matches.
