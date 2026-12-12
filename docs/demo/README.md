# Two passing tests, one missing order

[Watch the MP4](orders.mp4) · [View the animated preview](orders.gif) · [Run the example](../../README.md#try-it-locally)

This silent 30-second walkthrough uses locally recorded dbt and DataAutopsy output. The display shortens commands and test names, removes wait time and adds captions. The timestamps describe playback.

| Time | What happens |
|---|---|
| 0–5 s | Customer 7 places orders 101 and 102 in separate batches. The table should retain both orders. |
| 5–10 s | Both dbt unit tests pass. Each model selects the expected new order. |
| 10–17 s | The model keyed by customer keeps one row after batch 2. A full refresh keeps two. Retrying without new data leaves one missing. The checker exits 1. |
| 17–24 s | The model keyed by order keeps both rows on the same input. A repeat run agrees with a full refresh. The checker exits 0. |
| 24–30 s | The side-by-side comparison identifies order 101 as the missing row. |

The [native dbt proof](../../examples/dbt/proof.py) reads order IDs from synthetic tables. The [checker](../../dataautopsy_dbt/runner.py) reports aggregate counts for the [same two purchases](../../examples/dbt/cases/orders.json). No warehouse credentials or production records were used.
