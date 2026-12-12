# DataAutopsy reference run

Open [reference/report.html](reference/report.html) in a browser. The original measurements and source-file digests are in [reference/report.json](reference/report.json); the hourly evidence is also in [reference/hourly.parquet](reference/hourly.parquet).

## v1.6: 48 real hourly archives, three paired trials

- Window: 2015-01-01 00:00 UTC to 2015-01-03 00:00 UTC (exclusive).
- Withheld file: 2015-01-01 hour 15 UTC.
- Independent scan: **554,617 public events** and **12,195 unique opened-PR events** in the complete window.
- Recovery changed **11,954 → 12,195** (+241). The old snapshot stayed unchanged, re-ingesting the recovered file was a no-op, and the repaired report exactly matched the from-scratch report on every trial.

| Strategy | Raw files read | Raw records read | Median time | Median peak process RSS |
| --- | ---: | ---: | ---: | ---: |
| Repair the existing warehouse | 1 | 11,351 | 0.716 s | 113.8 MiB |
| Full rebuild from raw archive files | 48 | 554,617 | 18.472 s | 124.6 MiB |

**25.8× faster on this missing-hour workload.** This compares repair against reprocessing every raw source, not against a query over already-ingested facts. It is not a general DuckDB speed claim.

Collected on a Linux x86-64 cloud executor on 8 Dec 2026, using DuckDB 1.4.4, two threads, and a 256 MB engine memory setting. Peak process RSS is Linux VmHWM. Fresh worker processes and separate databases were used; OS file caches may be warm, and other audit jobs were running on the executor. Download, database preparation, copying the seed, and independent verification are excluded.

## Reproduce

```powershell
python -m pip install -r requirements.txt
python showcase.py --fetch --start 2015-01-01T00:00Z --hours 48 --skip 15 --repeat 3 --out benchmark-out
```

Source: [GH Archive public events](https://www.gharchive.org/).
