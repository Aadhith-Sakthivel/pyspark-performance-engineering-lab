| Experiment | Variant | Median s | Range s | Against baseline | Verdict |
|---|---|---:|---:|---:|---|
| join_strategy | sort_merge | 5.50 | 4.95 to 5.75 |  | baseline |
| join_strategy | broadcast_hint | 3.42 | 3.25 to 4.03 | 1.61x | faster |
| join_strategy | no_hint | 3.47 | 3.01 to 3.55 | 1.59x | faster |
| skewed_join | manual_repartition | 10.97 | 10.29 to 12.52 |  | baseline |
| skewed_join | salted | 11.94 | 11.17 to 13.21 | 0.92x | no clear difference |
| skewed_join | left_to_spark | 9.81 | 8.98 to 11.04 | 1.12x | no clear difference |
| partition_count | repartition_2000 | 8.77 | 8.59 to 9.40 |  | baseline |
| partition_count | repartition_32 | 4.27 | 3.53 to 4.34 | 2.05x | faster |
| partition_count | no_repartition | 4.99 | 4.49 to 5.35 | 1.76x | faster |
| coalesce_upstream | coalesce_1 | 21.80 | 20.59 to 25.14 |  | baseline |
| coalesce_upstream | neither | 8.82 | 7.82 to 9.23 | 2.47x | faster |
| coalesce_upstream | repartition_1 | 12.32 | 10.82 to 13.08 | 1.77x | faster |
| small_files | small_files | 1.79 | 1.74 to 2.74 |  | baseline |
| small_files | compacted | 1.28 | 0.99 to 1.72 | 1.39x | faster |
| python_udf | python_udf | 6.15 | 5.74 to 6.86 |  | baseline |
| python_udf | pandas_udf | 6.79 | 6.32 to 6.97 | 0.91x | no clear difference |
| python_udf | built_in | 1.72 | 1.60 to 1.75 | 3.58x | faster |
| late_filter | filter_last | 10.20 | 9.83 to 10.83 |  | baseline |
| late_filter | filter_first | 1.38 | 1.30 to 1.70 | 7.37x | faster |
| repeated_scans | scan_per_metric | 7.27 | 6.36 to 7.87 |  | baseline |
| repeated_scans | single_scan | 8.14 | 7.16 to 9.16 | 0.89x | no clear difference |
| repeated_scans | single_scan_bitmap | 3.61 | 3.43 to 3.79 | 2.01x | faster |
| filter_pushdown | filter_after_join | 0.85 | 0.74 to 0.94 |  | baseline |
| filter_pushdown | filter_before_join | 0.77 | 0.71 to 0.79 | 1.11x | no clear difference |
