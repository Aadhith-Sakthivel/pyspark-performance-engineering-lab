| Experiment | Variant | Median s | Range s | Against baseline | Verdict |
|---|---|---:|---:|---:|---|
| coalesce_upstream | coalesce_1 | 24.44 | 24.43 to 24.45 |  | baseline |
| coalesce_upstream | neither | 4.87 | 4.69 to 5.03 | 5.02x | faster |
| coalesce_upstream | repartition_1 | 6.33 | 5.82 to 6.50 | 3.86x | faster |
| filter_pushdown | filter_after_join | 0.60 | 0.57 to 0.64 |  | baseline |
| filter_pushdown | filter_before_join | 0.60 | 0.59 to 0.64 | 1.00x | no clear difference |
| join_strategy | sort_merge | 3.32 | 3.17 to 3.72 |  | baseline |
| join_strategy | broadcast_hint | 0.86 | 0.81 to 1.13 | 3.87x | faster |
| join_strategy | no_hint | 0.84 | 0.80 to 1.16 | 3.93x | faster |
| late_filter | filter_last | 3.98 | 3.78 to 4.27 |  | baseline |
| late_filter | filter_first | 0.86 | 0.85 to 0.92 | 4.60x | faster |
| partition_count | repartition_2000 | 5.14 | 4.98 to 5.31 |  | baseline |
| partition_count | repartition_32 | 1.35 | 1.27 to 1.53 | 3.81x | faster |
| partition_count | no_repartition | 1.14 | 1.07 to 1.17 | 4.51x | faster |
| python_udf | python_udf | 22.64 | 21.92 to 23.91 |  | baseline |
| python_udf | pandas_udf | 7.76 | 7.52 to 8.05 | 2.92x | faster |
| python_udf | built_in | 0.70 | 0.69 to 0.78 | 32.11x | faster |
| repeated_scans | scan_per_metric | 1.71 | 1.65 to 2.05 |  | baseline |
| repeated_scans | single_scan | 1.58 | 1.52 to 1.61 | 1.08x | faster |
| repeated_scans | single_scan_bitmap | 1.01 | 0.97 to 1.11 | 1.69x | faster |
| skewed_join | manual_repartition | 24.97 | 24.41 to 25.34 |  | baseline |
| skewed_join | salted | 9.64 | 9.49 to 10.30 | 2.59x | faster |
| skewed_join | left_to_spark | 7.86 | 7.43 to 8.02 | 3.18x | faster |
| small_files | small_files | 0.70 | 0.67 to 0.78 |  | baseline |
| small_files | compacted | 0.48 | 0.47 to 0.50 | 1.46x | faster |
