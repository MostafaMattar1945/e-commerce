# Project Discussion Q&A & 5-Minute Demo Script

## 5-Minute Demo Script
1. **Show status:** `powershell -NoProfile -ExecutionPolicy Bypass -File scripts\status.ps1` (Kafka 9092, MySQL 3307, NiFi 8443 UP).
2. **Start Spark:** `powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-spark.ps1 -v` in Terminal 1.
3. **Run Producer:** `powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-producer.ps1 --csv data/sample_20k.csv --max-rows 5000 --rate 500` in Terminal 2.
4. **Show NiFi UI:** Open `https://localhost:8443/nifi`, show `Ecom-ETL` queues/counters moving.
5. **Query MySQL views:** Run `SELECT * FROM vw_conversion_summary;`, `SELECT * FROM vw_top_products_latest LIMIT 5;`, `SELECT COUNT(*) FROM vw_abandoned_carts;`.

---

## 30+ Discussion Questions & Answers

1. **Why put Kafka between Producer, NiFi, and Spark?** Decouples ingestion from processing, buffers traffic spikes, and allows independent replay/scaling.
2. **Topic vs. Partition?** A topic is a logical stream (`raw-events`); partitions (3) are ordered, parallelizable append-only logs.
3. **Why key messages by `user_session`?** Same key hashes to the same partition, guaranteeing per-session event ordering.
4. **What does `acks='all'` do?** Waits for the broker to commit the message before acknowledging, preventing silent data loss.
5. **What is a consumer group?** A named group (`nifi-etl`) that tracks committed offsets per partition so restarts resume without re-reading everything.
6. **What is a NiFi FlowFile?** A data unit consisting of content (the JSON payload) and metadata attributes (`ev_type`, `reject_reason`, etc.).
7. **Why use `EvaluateJsonPath` + `RouteOnAttribute`?** Extracts key fields into attributes once so routing rules are fast and readable without re-parsing JSON.
8. **Why check `isEmpty()` before `toDecimal()` in NiFi EL?** Calling `toDecimal()` on an empty string throws an Expression Language error.
9. **Why `Output Grouping = One Line Per Object` in `JsonRecordSetWriter`?** Ensures each Kafka message is a single JSON object rather than a JSON array.
10. **Why not deduplicate in NiFi?** Exact deduplication requires a distributed cache service; documented as a known limitation.
11. **What is Spark Structured Streaming?** Micro-batch (or continuous) stream processing on DataFrames with fault-tolerant checkpoints.
12. **Event time vs. Processing time?** Event time (`event_time` from CSV) is when the user acted; processing time is when Spark/NiFi saw the record.
13. **Why use a 10-minute watermark?** Tolerates out-of-order arrivals across 3 Kafka partitions while bounding Spark's window state memory.
14. **Why `update` output mode instead of `append` or `complete`?** `update` emits only changed windows with their full current aggregate, ideal for MySQL upserts.
15. **Why `foreachBatch` + `pymysql` instead of `.format("jdbc")`?** Plain JDBC only appends; `foreachBatch` lets us run `INSERT ... ON DUPLICATE KEY UPDATE`.
16. **Why store `session_funnel` state in MySQL instead of Spark?** 4M+ events create millions of sessions; keeping state in MySQL avoids OOM in `local[*]`.
17. **How does `session_funnel` upsert combine batches?** Uses `GREATEST()` for flags/last_time, `LEAST()` for first_time, and `+` for event counts.
18. **What is checkpointing?** Spark saves Kafka offsets and state metadata to `.data/checkpoints/<query>` so restarts resume cleanly.
19. **Is this exactly-once or at-least-once?** At-least-once delivery with idempotent upserts for windowed tables (window totals are replaced, not added).
20. **Why use `category_id` instead of `category_code`?** `category_code` is ~98% empty in the dataset, whereas `category_id` is always populated.
21. **How is cart abandonment calculated?** `vw_abandoned_carts` selects sessions where `carted = 1 AND purchased = 0`.
22. **How is conversion rate calculated?** `vw_conversion_summary` divides `SUM(purchased)` by `SUM(viewed)` and `SUM(carted)`.
23. **How are trending products detected?** `vw_product_trend` uses MySQL 8 `LAG(purchases) OVER (PARTITION BY product_id ORDER BY window_start)` to label `UP`/`DOWN`/`FLAT`.
24. **Why `maxOffsetsPerTrigger = 5000`?** Keeps micro-batches small and responsive for live demos on a laptop.
25. **Why `spark.sql.shuffle.partitions = 4`?** Default 200 is overkill for `local[*]`; 4 reduces task scheduling overhead.
26. **Why `UTC` everywhere?** Prevents local timezone shifts between CSV timestamps, NiFi `processed_at`, Spark windows, and MySQL `DATETIME`.
27. **Why MySQL on port `3307`?** Avoids conflicting with any existing MySQL instance on the default `3306` port.
28. **Why portable tools instead of Docker/installers?** No admin rights on the machine; everything runs from `.tools/` and `.venv/`.
29. **Why `sample_20k.csv` in Git?** The full 488 MB CSV exceeds GitHub's 100 MB limit; the 20k sample lets any device test immediately.
30. **What are the main limitations?** Single Kafka broker, Spark `local[*]`, no NiFi deduplication, and historical CSV replay standing in for live traffic.
