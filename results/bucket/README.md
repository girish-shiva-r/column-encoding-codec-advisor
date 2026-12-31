# Small files from the Cloud Storage bucket `gs://bd-17-518713-bd17` (31 Dec 2026)

Everything except the table data (the `part-*` files of each layout and the `base/` copies, about 40 GB).
The SF10 timed results and advisor files are in [`../tpcds_sf10/`](../tpcds_sf10/) and not repeated here.

| Path | What |
|---|---|
| `logs/` | Logs of every cluster step: first checks and codec check (`first_checks`, `compat`), layout builds at SF1 and SF10 (`build_*`), answer checks of the 2 advisor layouts (`check_*`), timed sample (`sample_*`), ablation build (`build_stats`), timed rounds (`round1_*`), and the unattended chain (`build_all`, `after_build`) |
| `tpcds_advisor/` | Codec/encoding check on the PC (`compat.json`) and on the cluster (`compat_cluster.json`), column profiles, SF1 costs, reads and storage |
| `tpcds_reference/` | Reference answers of all 103 queries at SF1 on Spark and Hive (PC answer check) |
| `tpcds_sf1/<layout>/`, `tpcds_sf10/<layout>/` | Each layout's `manifest.json` (tables, schema, format, codec, sizes); the 2 SF10 advisor layouts also have their answer checks on both engines (`results/smoke_*.jsonl`) |
| `tpcds_sf1/advisor/` | Advisor inputs and plan at SF1 |
