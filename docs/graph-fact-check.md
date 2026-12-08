# Graph Fact-Check Log

All numbers in the 7 inline SVG graphs in `E-Commerce Pipeline.html` were verified against the repository's actual files:
- **CSV (`2020-Jan.csv`):** 20,000 rows, `2020-02-01 00:00:01` -> `08:01:31 UTC`; 1,861 rows (9.3%) with empty or `<= 0` price.
- **Producer (`producer-with-data.py`):** `time.sleep(0.05)` = 20 msg/s (~16.7 min for 20,000 rows); 6-field JSON payload.
- **NiFi:** 5 processors (`ConsumeKafka` -> `QueryRecord` -> `UpdateAttribute` -> `JoltTransformJSON` -> `PublishKafka`) + 3 controller services (`Kafka3ConnectionService`, `JsonTreeReader`, `JsonRecordSetWriter`).
- **Spark (`spark_streamingtodata.py`):** `shuffle.partitions = 2`, `driver.memory = 512m`, `maxOffsetsPerTrigger = 5000`, `startingOffsets = latest`, 1-minute tumbling window + 1-minute watermark, 15s trigger, `outputMode("update")`.
- **SQLite (`ecommerce_analytics.db`):** `product_metrics` table has `16,064` rows, 12 columns, composite PK `(window_start, product)`.
