# Contributing to DataAutopsy

Reproduce the discrepancy with the smallest set of synthetic batches you can. Include the intended row identity, installed versions, the expected final rows and the first unexpected checkpoint. Please leave warehouse profiles, real rows, credentials and raw dbt logs out of issues.

## Local checks

```sh
uv sync --locked --python 3.13
uv run --locked python -m unittest discover -s tests_dbt -v
uv run --locked python -m unittest -v
uv run --locked python examples/dbt/proof.py
uv build
```

The first suite includes real dbt subprocesses. The second covers the original archive workflow. Use `uv run --locked python -m unittest discover -s tests_dbt -p test_compare.py` for a focused comparator run. The native proof exits successfully when it reproduces the deliberate loss and verifies the control.

## Reviewing a change

- Add a failing case and a nearby passing example. For a wrong key, change the key while keeping input bytes fixed.
- Check both the exit code and fresh report. A failed process alone cannot establish a discrepancy.
- Run the relevant tests and list failures, platform skips and untested behavior in the pull request.
- When changing adapter support, verify a real seed, incremental write and full refresh. Retain the check that unrelated or stale log evidence is rejected.
- When changing the skill, exercise the [behavior checklist](docs/agent-setup.md#behavior-to-check). Keep the CLI usable without an agent.
- Run `uv run --locked python -m unittest tests_dbt.test_install -v` for installer changes. Test the wheel outside the checkout using the [standalone trial](docs/agent-setup.md#in-another-checkout) with the wheel path in place of the source directory.
