# Spark Structured Streaming Jobs (`spark/stream_analytics.py`)

All 6 streaming queries run in a single `local[*]` SparkSession (`UTC` timezone, 10-minute event-time watermark, `maxOffsetsPerTrigger = 5000`).

## Why `update` mode + MySQL `foreachBatch` upserts
In `update` output mode, Spark emits the **full current value** of any window that changed in the micro-batch. Using `foreachBatch` with `pymysql` `INSERT ... ON DUPLICATE KEY UPDATE` replaces the window's row idempotently, which plain JDBC `append` cannot do.

## Queries
1. **`sales_per_minute`**: Filters `event_type == 'purchase'`, groups by 1-minute `event_ts` window -> `sales_per_minute`.
2. **`event_counts_per_minute`**: Groups all events by 1-minute `event_ts` window and `event_type` -> `event_counts_per_minute`.
3. **`product_window_stats`**: Groups by 1-hour `event_ts` window, `product_id`, `brand` with conditional counts (`views`, `carts`, `removes`, `purchases`, `revenue`) -> `product_window_stats`.
4. **`category_sales_window`**: Filters `purchase`, groups by 1-hour `event_ts` window and `category_id` -> `category_sales_window`.
5. **`session_funnel`**: Per-micro-batch `groupBy(user_session)` in `append` mode, upserting into `session_funnel` with `GREATEST`/`LEAST` and additive counters so session state lives in MySQL rather than Spark memory.
6. **`rejected_counts`**: Reads `rejected-events`, groups by 1-minute processing-time window and `reject_reason` -> `rejected_counts`.
