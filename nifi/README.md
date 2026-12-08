# NiFi Flow (`E-Commerce ETL`)

> **Note:** Rebuilt from the 13 NiFi screenshots in the repository root (`controller services.png`, `full nifi picture.png`, and `processor 1..5 *.png`).

## Controller Services (Root Canvas: `NiFi Flow`, all Enabled)
1. `Kafka3ConnectionService` (`bootstrap.servers = localhost:9092`)
2. `JsonTreeReader`
3. `JsonRecordSetWriter`

## Processors (5)
1. **ConsumeKafka** (`raw_ecommerce_events`, `Group ID = nifi-etl-group`, `Auto Offset Reset = earliest`, `Commit Offsets = true`) -> `success`
2. **QueryRecord** (`valid_price = SELECT * FROM FLOWFILE WHERE price > 0`, `Include Zero Record FlowFiles = false`; `failure`/`original` auto-terminated) -> `valid_price`
3. **UpdateAttribute** (`pipeline_stage = cleaned`, `processed_at = ${now():format('yyyy-MM-dd HH:mm:ss')}`, `source_system =  nifi-etl`) -> `success`
4. **JoltTransformJSON** (`Modify - Overwrite`, injects `pipeline_stage`, `processed_at`, `source_system` into JSON content) -> `success`
5. **PublishKafka** (`cleaned_ecommerce_events`, `Delivery Guarantee = Guarantee Replicated Delivery`, `Transactions Enabled = true`; `success`/`failure` auto-terminated)
