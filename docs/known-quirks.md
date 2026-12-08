# Known Quirks & Design Limits

1. **`2020-Jan.csv` date range:** Despite the filename, the 20,000 rows are from **2020-02-01 00:00:01 to 08:01:31 UTC**.
2. **Invalid prices (9.3%):** `1,861` of `20,000` rows have empty or `<= 0` price and are dropped by NiFi's `QueryRecord` (`WHERE price > 0`, `Include Zero Record FlowFiles = false`).
3. **Leading space in `source_system`:** NiFi's `UpdateAttribute` sets `source_system = " nifi-etl"` (with a leading space), which is preserved in `ecommerce_analytics.db`.
4. **Per-product window approximations:** `abandoned_carts = GREATEST(cart_adds - purchases, 0)` and `conversion_rate_pct = (purchases / views) * 100` are per-product, per-minute approximations (not session-based).
5. **`startingOffsets = latest`:** Spark must be started **before** `producer-with-data.py` sends events to `cleaned_ecommerce_events`.
