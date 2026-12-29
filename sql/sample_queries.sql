-- Queries for the lab's tables. Change workspace.sparklab if you changed conf/lab.yml.

-- Median time of each variant
SELECT experiment, variant, role, COUNT(*) AS runs,
       ROUND(MEDIAN(seconds), 2) AS median_s, MIN(seconds) AS min_s, MAX(seconds) AS max_s
FROM workspace.sparklab.benchmark_runs
GROUP BY ALL
ORDER BY experiment, median_s DESC;

-- Is a join key skewed? Compare the largest key with the average.
SELECT MAX(n) AS largest_key, ROUND(AVG(n), 1) AS average_key, ROUND(MAX(n) / SUM(n) * 100, 1) AS largest_pct
FROM (SELECT account_id, COUNT(*) AS n FROM workspace.sparklab.transactions GROUP BY account_id);

-- Is a table made of small files?
DESCRIBE DETAIL workspace.sparklab.transactions_small_files;

-- Compare two spellings of the same query
EXPLAIN FORMATTED
SELECT m.category, SUM(t.amount)
FROM workspace.sparklab.transactions t JOIN workspace.sparklab.merchants m USING (merchant_id)
WHERE t.txn_date >= '2026-06-01' AND t.txn_date < '2026-07-01'
GROUP BY m.category;
