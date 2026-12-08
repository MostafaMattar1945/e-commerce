import csv
import json
import time
from kafka import KafkaProducer

CSV_PATH = "2020-Jan.csv"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

event_map = {
    "view": "view",
    "cart": "add_to_cart",
    "purchase": "purchase",
    "remove_from_cart": "remove_from_cart"
}
print("Sending events to raw_ecommerce_events... Press Ctrl+C to stop.")
with open(CSV_PATH, mode="r", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    for row in reader:
        raw_price = row.get("price", "").strip()
        try:
            price = float(raw_price) if raw_price else None
        except ValueError:
            price = None

        brand = row.get("brand", "").strip()
        product_id = row.get("product_id", "").strip()
        product = f"{brand} ({product_id})" if brand else f"Product_{product_id}"

        category = row.get("category_code", "").strip() or row.get("category_id", "").strip()
        raw_event = row.get("event_type", "").strip()
        event_type = event_map.get(raw_event, raw_event)
        timestamp = row.get("event_time", "").replace(" UTC", "").strip()

        payload = {
            "user_id": row.get("user_id", "").strip(),
            "event_type": event_type,
            "product": product,
            "category": category,
            "price": price,
            "timestamp": timestamp
        }

        producer.send("raw_ecommerce_events", value=payload)
        time.sleep(0.05)

producer.flush()