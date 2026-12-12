# Testing public incremental models

## Replaying two unmodified SQL files

The [public example project](https://github.com/SaUgKi1773/data-engineering-demo/tree/2e7e026e3b62ec4715377d70b16783034e5a628d/dbt/models/silver) uses a strict ingestion watermark and extracts JSON fields. We reviewed the two SQL files below, kept their bytes unchanged and supplied invented rows in a generated local project. No third-party dbt project, profiles or warehouse data are required.

| Model | Input | What to check |
|---|---|---|
| [core_continents.sql](https://github.com/SaUgKi1773/data-engineering-demo/blob/2e7e026e3b62ec4715377d70b16783034e5a628d/dbt/models/silver/core_continents.sql) | [Tied watermark](../examples/field/core_continents.json) | A new ID arrives with the previous maximum ingestion value. A strict greater-than test skips it. |
| [states.sql](https://github.com/SaUgKi1773/data-engineering-demo/blob/2e7e026e3b62ec4715377d70b16783034e5a628d/dbt/models/silver/states.sql) | [Ordered values](../examples/field/states.json) | Both new IDs have higher ingestion values. |

On the pinned DuckDB environment, `core_continents` kept **2 of 3** rows at batch 2 and on retry (exit 1). The ordered `states` case kept **3 of 3** at both checkpoints (exit 0). Both checks verified six distinct dbt invocations each.

These are synthetic tests of the model SQL on DuckDB. Ingestion values are integers representing order. The first example assumes ties can occur across batches and every ID must survive. If a data producer guarantees strictly increasing values across deliveries, that counterexample falls outside its contract.

### Reproduce locally

From the [configured checkout](../README.md#try-it-locally), download the pinned files into a fresh directory. Review their contents before running them. The third-party SQL stays outside this distribution.

```powershell
$base = 'https://raw.githubusercontent.com/SaUgKi1773/data-engineering-demo/2e7e026e3b62ec4715377d70b16783034e5a628d/dbt/models/silver/'
New-Item -ItemType Directory -Path runs/field-sql -ErrorAction Stop
foreach ($name in 'core_continents', 'states') {
    Invoke-WebRequest "$base$name.sql" -OutFile "runs/field-sql/$name.sql"
    Get-FileHash "runs/field-sql/$name.sql" | Format-List
}
```

| File | Expected SHA-256 |
|---|---|
| core_continents.sql | `29678c4fb38c3aebd8b594849d613e38ea2e6453a5eb0377c0d8c5232064edaf` |
| states.sql | `b9837de8b9d8b5747f492e9cf56be2ac413b41bea474ace3186dce22b277b6f9` |

Run each command separately after review. Use fresh output paths for repeats.

```sh
uv run --locked dataautopsy check --model runs/field-sql/core_continents.sql --configured-key id --case examples/field/core_continents.json --out runs/verified-core_continents
uv run --locked dataautopsy check --model runs/field-sql/states.sql --configured-key id --case examples/field/states.json --out runs/verified-states
```

## Unsupported project dependencies

On 2026-12-12, two public SQL models from independent repositories were submitted unchanged to the checker. Each returned `inconclusive / unsupported` at preflight with exit 2. A separate direct call to `contract.validate_scope` also rejected each with `unsupported`. No dbt execution occurred and the results say nothing about the correctness of the upstream models.

| Upstream model | License | Relevant differences from supported scope |
|---|---|---|
| [Elementary `data_monitoring_metrics.sql`](https://github.com/elementary-data/dbt-data-reliability/blob/09516ff7e229563b7b89863c29137e5ab1a92e32/models/edr/data_monitoring/data_monitoring/data_monitoring_metrics.sql) | [Apache-2.0](https://github.com/elementary-data/dbt-data-reliability/blob/09516ff7e229563b7b89863c29137e5ab1a92e32/LICENSE) | Package macros construct the query and configuration. The strategy is set by a macro. |
| [Gnosis `int_bridges_flows_daily.sql`](https://github.com/gnosischain/dbt-cerebro/blob/cf101c9c9d4cca14c10d2717d3aabc4a67464ca1/models/bridges/intermediate/int_bridges_flows_daily.sql) | [MIT](https://github.com/gnosischain/dbt-cerebro/blob/cf101c9c9d4cca14c10d2717d3aabc4a67464ca1/LICENSE) | ClickHouse `insert_overwrite`, `ref`, a project macro and daily grouping differ from the standalone DuckDB contract. |

The CLI requires a key and case. Elementary specifies `id` in metadata for deduplication but no inline dbt `unique_key`. Gnosis has no inline `unique_key` and uses a composite ordering expression for partition replacement. We supplied `id` and `date` as placeholders, not as claims about dbt keys. Neither model contains a `source()` that can be matched to a case. The orders case only supplies valid preflight input. The verdict does not identify which construct caused rejection.

With the pinned environment installed, use new output directories and original compliant filenames to reproduce the CLI checks in PowerShell.

```powershell
Invoke-WebRequest 'https://raw.githubusercontent.com/elementary-data/dbt-data-reliability/09516ff7e229563b7b89863c29137e5ab1a92e32/models/edr/data_monitoring/data_monitoring/data_monitoring_metrics.sql' -OutFile "$env:TEMP/data_monitoring_metrics.sql"
Invoke-WebRequest 'https://raw.githubusercontent.com/gnosischain/dbt-cerebro/cf101c9c9d4cca14c10d2717d3aabc4a67464ca1/models/bridges/intermediate/int_bridges_flows_daily.sql' -OutFile "$env:TEMP/int_bridges_flows_daily.sql"
Get-FileHash "$env:TEMP/data_monitoring_metrics.sql" # F87E9D4AC5AD6F2429EB4EE2D4A17AE932F581D1FE49B278C87779A64B76E42D
Get-FileHash "$env:TEMP/int_bridges_flows_daily.sql" # 5CEC8CB80D9ECB33EC2188B057A3F7C3116B267D6831C62459C81F387399B5C6
uv run --locked dataautopsy check --model "$env:TEMP/data_monitoring_metrics.sql" --configured-key id --case examples/dbt/cases/orders.json --out runs/field_elementary_corrected
uv run --locked dataautopsy check --model "$env:TEMP/int_bridges_flows_daily.sql" --configured-key date --case examples/dbt/cases/orders.json --out runs/field_cerebro_corrected
```

Only run reviewed SQL. The checker is not a sandbox and preflight is not a security guarantee. Verify the hashes before reproducing.

## A narrowed watermark pattern

Gnosis's [incremental filter macro](https://github.com/gnosischain/dbt-cerebro/blob/cf101c9c9d4cca14c10d2717d3aabc4a67464ca1/macros/db/get_incremental_filter.sql) has a microbatch branch with a strict `> max(target date)` lower watermark. The existing [`by_event_time.sql`](../examples/dbt/models/by_event_time.sql) isolates this idea using integer event times, one source and `delete+insert`. [`by_arrival.sql`](../examples/dbt/models/by_arrival.sql) is a control using monotonic arrival instead. The synthetic [events case](../examples/dbt/cases/events.json) delivers event times 10 and 12, then 11 and 13, with strictly increasing arrival numbers. Under full-refresh equivalence, the strict time watermark should miss event 11 while the arrival control should include it. Run the commands sequentially with unused paths.

```powershell
uv run --locked dataautopsy check --model examples/dbt/models/by_event_time.sql --configured-key event_id --case examples/dbt/cases/events.json --out runs/field-watermark --timeout-s 900
uv run --locked dataautopsy check --model examples/dbt/models/by_arrival.sql --configured-key event_id --case examples/dbt/cases/events.json --out runs/field-arrival --timeout-s 900
```

Both local runs used identical case bytes. The event-time filter kept 3 of 4 rows at batch 2 and on retry (exit 1). The arrival control kept all 4 at both checkpoints (exit 0).

This test isolates a filter rule. It omits ClickHouse, aggregation, partition replacement, the upper microbatch bound and scheduling assumptions. The upstream microbatch branch uses append while the local exercise uses `delete+insert`. These results establish no defect in Gnosis.
