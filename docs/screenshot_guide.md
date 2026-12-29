# Screenshot guide

The images in `screenshots/` come from the run on 29 December 2026. To make new ones, run notebooks `01` to `07` in order, then capture these. Crop to the cell, because the page around it can show your email address.

| File | Where | What it shows |
|---|---|---|
| `01_tables.png` | Notebook 01, last table | Row counts, file counts and sizes of the generated tables |
| `02_skew.png` | Notebook 02, second table | Rows per partition before and after salting |
| `03_plans.png` | Notebook 02, "The same join, two plans" | Plan of the forced sort-merge join |
| `04_skew_results.png` | Notebook 04, output and result table | Timings of the three skew variants |
| `05_benchmark_report.png` | Notebook 07, first table | Medians, ranges and speedups |
| `06_query_history.png` | Notebook 07, second table | Task time recorded by the platform. It can lag, so wait a few minutes and run the cell again if rows are missing |
| `07_profile_baseline.png` | Query History, a 25-second query of notebook 04, "See query profile", the shuffle of `transactions` | Partitions written and read with the manual repartition |
| `08_profile_optimized.png` | The same for an 8-second query without the repartition | Partitions combined by Spark |

Pulling new commits clears the notebook outputs, so take the screenshots first.
