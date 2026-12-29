# Design decisions

**1. Every variant ends in a small collected result.** The result is needed for the comparison anyway, and it makes Spark run the whole query. It also avoids writing output tables, which would add storage time to every measurement.

**2. Medians and ranges, not averages.** One slow run can move an average a lot. A verdict needs the two ranges to be fully apart. This is strict on purpose: with five runs each, chance alone would separate them in that direction about once in 252 tries.

**3. Variants take turns.** Running all baselines first would mix the effect of the change with anything that drifts, such as caches warming up. The order rotates each round.

**4. "Optimized" is a label, not a promise.** Roles were set after a short trial run, before the recorded runs. Salting was first labelled as the optimized skew variant. The trial showed that simply removing the repartition was quicker, so that became the recommendation. After the recorded runs, a third version of the repeated-scans query was added because the second had not helped, and all three were measured again together.

**5. The skew variants all use a sort-merge join.** Spark might pick different joins otherwise, and the comparison would then measure the join and not the skew.

**6. A repartition on the join key blocks AQE's skew handling.** AQE splits large partitions only in shuffles it planned itself. A test lowers the thresholds and checks the final plan: the join is split without the manual repartition and not split with it. This is open-source Spark 4.2.0. The Databricks query profiles suggest the hot partition was split in both versions there, and that the repartition did harm by stopping Spark from combining small partitions.

**7. AQE's default threshold matters.** A partition must be larger than 256 MB, and well above the median, before AQE splits it. The hot partition in the local run is below that, so AQE left it alone. The threshold was not lowered to get a better result.

**8. Salting uses the transaction number, not `rand()`.** If a task is retried, a random salt could send a row to a different partition and lose or repeat it. The time for the salted variant includes finding the hot keys.

**9. No configuration tuning.** Serverless compute allows only a few Spark settings, and most of these problems are in the query. All fixes are changes to code or file layout.

**10. UDFs receive whole cents.** During development, an Arrow UDF that took the decimal column straight from a Parquet scan hung on local Spark 4.2.0. The cause was not found. Integers are exact and avoid it. All three variants use the same input.

**11. Background compaction is turned off.** Predictive optimization is disabled for the lab's schema, and automatic compaction for the two file-layout tables. Otherwise the small files could be merged between runs.

## Assumptions

- Resent transactions are exact copies. The early filter is only correct because both copies have the same date. If a copy could arrive with a corrected date, filtering first would change the answer.
- The number of days is known and small. Counting days as bits depends on that.

## Limitations

- Runs shorter than about a second, such as the small-files test on Databricks, are mostly fixed overhead. Their ratios say little about longer jobs.
- Query history is matched to runs by start time, so it covers only the three experiments with longer runs. Its shuffle column was zero although the query profile shows 1.40 GB shuffled, all of it read locally, so that column is not used.
- Local mode runs everything in one process. Shuffles never cross a network, so they look cheaper than on a cluster.
- Runs are warm. A first run after a cluster starts would be slower.
- Serverless compute may add or remove capacity between runs, and there is no way to pin it. Differences there need more caution than local ones.
- Local input sizes are not reported, because Spark's own figure was far below the real file sizes.
- Stage metrics come from Spark's REST API, which serverless compute does not have.

## Licence

No licence is included yet, so others may read the code but not reuse it. MIT is a common choice if you want to allow reuse.
