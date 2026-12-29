# Screenshot guide

Run notebooks `01` to `07` in order, then capture these. Save them in `screenshots/` with the names shown. Hide the browser address bar and your email first.

| File | Where | What it shows |
|---|---|---|
| `01_tables.png` | Notebook 01, last table | Row counts, file counts and sizes of the generated tables |
| `02_skew.png` | Notebook 02, second table | Rows per partition before and after salting |
| `03_plans.png` | Notebook 02, "The same join, two plans" | Sort-merge join against broadcast join |
| `04_join_results.png` | Notebook 03, result table | Timings of the three join variants |
| `05_skew_results.png` | Notebook 04, result table | Timings of the three skew variants |
| `06_benchmark_report.png` | Notebook 07, first table | All experiments with medians, ranges and verdicts |
| `07_query_history.png` | Notebook 07, third output | Shuffle and spill recorded by the platform, if available |
| `08_query_profile.png` | Notebook 04, "See performance" under the cell, then a query | Query profile of the skewed join |
