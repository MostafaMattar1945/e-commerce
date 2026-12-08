# NiFi ETL Flow (`Ecom-ETL`)

The NiFi flow runs inside the `Ecom-ETL` Process Group and performs per-message validation, enrichment, and routing between Kafka topics.

## Controller Services
- **`Kafka3ConnectionService`**: Connects to `localhost:9092` using `PLAINTEXT` for both `ConsumeKafka` and `PublishKafka`.
- **`JsonTreeReader`**: Parses each incoming JSON FlowFile using an explicit 9-field Avro schema (`EcommerceEvent`).
- **`JsonRecordSetWriter`**: Serializes modified records back to JSON with `Output Grouping = One Line Per Object` so each Kafka message remains a single JSON object.

## Processors (in canvas order)
1. **`ConsumeKafka_Raw` (`ConsumeKafka`)**: Subscribes to `raw-events` (`group.id = nifi-etl`, `auto.offset.reset = earliest`, 3 concurrent tasks to match the 3 partitions). Uses `FLOW_FILE` strategy so each Kafka message is one FlowFile.
2. **`EvaluateJsonPath_Fields` (`EvaluateJsonPath`)**: Extracts `event_type`, `price`, `user_id`, `product_id`, `user_session`, and `event_time` into FlowFile attributes (`ev_*`). Malformed JSON (`failure` / `unmatched`) routes directly to `PublishKafka_Rejected`.
3. **`UpdateAttribute_Validate` (`UpdateAttribute`)**: Evaluates `reject_reason` using NiFi Expression Language, checking emptiness *before* numeric conversion: `missing_ids` -> `bad_event_type` -> `bad_price` -> `bad_time`, or `""` when valid.
4. **`RouteOnAttribute_ValidOrInvalid` (`RouteOnAttribute`)**: Routes `invalid` (`${reject_reason:isEmpty():not()}`) to the rejected branch, and `unmatched` (valid) to the clean branch.
5. **`UpdateRecord_Clean` (`UpdateRecord`)**: Replaces null/empty `/brand` and `/category_code` with `'unknown'` and adds `/processed_at` in UTC ISO-8601 format.
6. **`PublishKafka_Clean` (`PublishKafka`)**: Publishes cleaned events to `clean-events` keyed by `${ev_session}` to preserve per-session ordering.
7. **`UpdateRecord_Rejected` (`UpdateRecord`)**: Adds `/reject_reason` from `${reject_reason}` to invalid records.
8. **`PublishKafka_Rejected` (`PublishKafka`)**: Publishes invalid events to `rejected-events` for auditing and Spark `rejected_counts`.
