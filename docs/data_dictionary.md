# Data dictionary

All data is synthetic. Each value is a hash of the row number and the seed in `conf/lab.yml`.

## transactions

| Column | Type | Meaning |
|---|---|---|
| `txn_id` | bigint | Transaction number. About 1% appear twice, as exact copies |
| `account_id` | bigint | Account. Account 1 holds about half of all rows |
| `merchant_id` | bigint | Merchant, spread evenly |
| `txn_date` | date | 360 days from 1 January 2026. Files are ordered by this column |
| `amount` | decimal(12,2) | 0.01 to 5,000.00 |
| `country` | string | One of eight country codes |
| `channel` | string | POS, ONLINE, ATM or TRANSFER |
| `txn_type` | string | PURCHASE, or REFUND for about 5% |
| `description` | string | Reference text of 57 characters. It makes rows wide enough for shuffles to matter |

`transactions_small_files` and `transactions_compacted` hold the same rows in different file layouts.

## accounts

| Column | Type | Meaning |
|---|---|---|
| `account_id` | bigint | Key |
| `segment` | string | RETAIL, PREMIUM, BUSINESS or CORPORATE |
| `branch_id` | int | 1 to 200 |
| `fee_rate` | decimal(6,4) | 0.0001 to 0.0200 |
| `holder_token` | string | 64-character hash that stands in for holder details |

## merchants

| Column | Type | Meaning |
|---|---|---|
| `merchant_id` | bigint | Key |
| `merchant_name` | string | Made-up name |
| `category` | string | One of six categories |
| `merchant_fee` | decimal(6,4) | 0.0001 to 0.0300 |

## benchmark_runs

One row for each timed run. Columns after `results_match` are filled for local runs only, because serverless compute does not expose them.

| Column | Meaning |
|---|---|
| `run_id`, `experiment`, `variant`, `role`, `repetition` | Which run this is |
| `started_at`, `seconds` | Start time in UTC and wall-clock time |
| `rows_processed` | Rows in the transactions table |
| `results_match` | Always true. A mismatch stops the run instead of being stored |
| `tasks` | Tasks completed |
| `shuffle_read_mb`, `shuffle_write_mb`, `spill_mb` | Data shuffled and spilled to disk |
| `slowest_task_s`, `median_task_s` | Task times in the stage that had the slowest task. A wide gap points to skew |
