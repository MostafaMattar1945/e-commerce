# Architecture & Event Journey

```mermaid
flowchart LR
    CSV["CSV (data/2020-Feb.csv)"] -->|"producer.py (key=user_session)"| RAW["Kafka: raw-events (3 partitions)"]
    RAW -->|"ConsumeKafka"| NIFI["Apache NiFi (Ecom-ETL)"]
    NIFI -->|"Valid: fill nulls + processed_at"| CLEAN["Kafka: clean-events (3 partitions)"]
    NIFI -->|"Invalid: add reject_reason"| REJ["Kafka: rejected-events (1 partition)"]
    CLEAN -->|"Spark Structured Streaming"| SPARK["PySpark (10m watermark, 1m/1h windows)"]
    REJ -->|"Spark Structured Streaming"| SPARK
    SPARK -->|"foreachBatch pymysql upserts"| MYSQL["MySQL 8.4 (6 tables + 5 views)"]
```

## One Event's Journey
1. **CSV -> Producer:** `producer.py` reads a row, converts `NaN` to JSON `null`, and publishes it to `raw-events` with `key = user_session` so all events for a session stay ordered in the same partition.
2. **NiFi `ConsumeKafka_Raw` -> `EvaluateJsonPath_Fields`:** Reads the JSON message as a single FlowFile and extracts `ev_type`, `ev_price`, `ev_user`, `ev_product`, `ev_session`, and `ev_time` into FlowFile attributes.
3. **`UpdateAttribute_Validate` -> `RouteOnAttribute_ValidOrInvalid`:**
   - **Valid row:** `reject_reason` is `""`. `UpdateRecord_Clean` replaces empty `brand`/`category_code` with `'unknown'` and adds `processed_at` (UTC), then `PublishKafka_Clean` writes to `clean-events`.
   - **Bad row (e.g. `price <= 0` or missing ID):** `reject_reason` is set (e.g. `bad_price`). `UpdateRecord_Rejected` adds `reject_reason` and `PublishKafka_Rejected` writes to `rejected-events`.
4. **Spark -> MySQL:** `stream_analytics.py` parses `event_time` to UTC `event_ts`, applies a 10-minute watermark, computes 1-minute/1-hour windowed aggregations and session funnels, and upserts into MySQL via `foreachBatch`.
