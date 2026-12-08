"""
Spark Structured Streaming Analytics for Real-time E-commerce Events.

Purpose: Consumes clean-events (and rejected-events) from Kafka, computes
         windowed aggregations and session funnels in UTC event-time, and
         upserts results into MySQL using foreachBatch.
Inputs:  Kafka topics clean-events, rejected-events.
Outputs: MySQL tables (sales_per_minute, event_counts_per_minute,
         product_window_stats, category_sales_window, session_funnel, rejected_counts).
"""

import argparse
import os
import sys

from pyspark.sql import functions as F

from common import (
    CLEAN_EVENT_SCHEMA,
    REJECTED_EVENT_SCHEMA,
    checkpoint_uri,
    get_spark_session,
    write_upsert,
)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Spark Structured Streaming analytics.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Print batch row counts and latency")
    args = parser.parse_args()

    spark = get_spark_session()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092").replace("localhost:", "127.0.0.1:")
    topic_clean = os.getenv("TOPIC_CLEAN", "clean-events")
    topic_rejected = os.getenv("TOPIC_REJECTED", "rejected-events")

    # Read clean-events from Kafka; maxOffsetsPerTrigger keeps micro-batches demo-friendly
    raw_clean = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic_clean)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 5000)
        .load()
    )

    events = (
        raw_clean.select(F.from_json(F.col("value").cast("string"), CLEAN_EVENT_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn(
            "event_ts",
            F.to_timestamp(F.regexp_replace(F.col("event_time"), " UTC$", ""), "yyyy-MM-dd HH:mm:ss"),
        )
        .filter(F.col("event_ts").isNotNull())
        # 10-minute watermark tolerates slight out-of-order arrivals across 3 Kafka partitions
        .withWatermark("event_ts", "10 minutes")
    )

    # 1. sales_per_minute
    sales_df = (
        events.filter(F.col("event_type") == "purchase")
        .groupBy(F.window("event_ts", "1 minute"))
        .agg(
            F.round(F.sum("price"), 2).alias("revenue"),
            F.count("*").alias("purchases"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "revenue",
            "purchases",
        )
    )
    sales_sql = """
        INSERT INTO sales_per_minute (window_start, window_end, revenue, purchases)
        VALUES (%s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            window_end = VALUES(window_end),
            revenue = VALUES(revenue),
            purchases = VALUES(purchases)
    """
    sales_df.writeStream.outputMode("update").option(
        "checkpointLocation", checkpoint_uri("sales_per_minute")
    ).foreachBatch(
        lambda df, bid: write_upsert(
            df, bid, sales_sql, lambda r: (r.window_start, r.window_end, float(r.revenue), int(r.purchases)),
            "sales_per_minute", args.verbose
        )
    ).start()

    # 2. event_counts_per_minute
    counts_df = (
        events.groupBy(F.window("event_ts", "1 minute"), F.col("event_type"))
        .agg(F.count("*").alias("events"))
        .select(F.col("window.start").alias("window_start"), "event_type", "events")
    )
    counts_sql = """
        INSERT INTO event_counts_per_minute (window_start, event_type, events)
        VALUES (%s, %s, %s)
        ON DUPLICATE KEY UPDATE events = VALUES(events)
    """
    counts_df.writeStream.outputMode("update").option(
        "checkpointLocation", checkpoint_uri("event_counts_per_minute")
    ).foreachBatch(
        lambda df, bid: write_upsert(
            df, bid, counts_sql, lambda r: (r.window_start, r.event_type, int(r.events)),
            "event_counts_per_minute", args.verbose
        )
    ).start()

    # 3. product_window_stats (1-hour tumbling window)
    prod_df = (
        events.groupBy(F.window("event_ts", "1 hour"), F.col("product_id"), F.col("brand"))
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("carts"),
            F.sum(F.when(F.col("event_type") == "remove_from_cart", 1).otherwise(0)).alias("removes"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("revenue"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "product_id", "brand", "views", "carts", "removes", "purchases", "revenue"
        )
    )
    prod_sql = """
        INSERT INTO product_window_stats
            (window_start, window_end, product_id, brand, views, carts, removes, purchases, revenue)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            window_end = VALUES(window_end), brand = VALUES(brand),
            views = VALUES(views), carts = VALUES(carts), removes = VALUES(removes),
            purchases = VALUES(purchases), revenue = VALUES(revenue)
    """
    prod_df.writeStream.outputMode("update").option(
        "checkpointLocation", checkpoint_uri("product_window_stats")
    ).foreachBatch(
        lambda df, bid: write_upsert(
            df, bid, prod_sql,
            lambda r: (r.window_start, r.window_end, int(r.product_id), r.brand,
                       int(r.views), int(r.carts), int(r.removes), int(r.purchases), float(r.revenue)),
            "product_window_stats", args.verbose
        )
    ).start()

    # 4. category_sales_window (1-hour tumbling window)
    cat_df = (
        events.filter(F.col("event_type") == "purchase")
        .groupBy(F.window("event_ts", "1 hour"), F.col("category_id"))
        .agg(F.count("*").alias("purchases"), F.round(F.sum("price"), 2).alias("revenue"))
        .select(F.col("window.start").alias("window_start"), "category_id", "purchases", "revenue")
    )
    cat_sql = """
        INSERT INTO category_sales_window (window_start, category_id, purchases, revenue)
        VALUES (%s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE purchases = VALUES(purchases), revenue = VALUES(revenue)
    """
    cat_df.writeStream.outputMode("update").option(
        "checkpointLocation", checkpoint_uri("category_sales_window")
    ).foreachBatch(
        lambda df, bid: write_upsert(
            df, bid, cat_sql, lambda r: (r.window_start, int(r.category_id), int(r.purchases), float(r.revenue)),
            "category_sales_window", args.verbose
        )
    ).start()

    # 5. session_funnel (state lives in MySQL via additive/GREATEST/LEAST upserts)
    sess_sql = """
        INSERT INTO session_funnel
            (user_session, user_id, first_event_time, last_event_time,
             viewed, carted, purchased, cart_events, purchase_events)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            user_id = COALESCE(VALUES(user_id), user_id),
            first_event_time = LEAST(first_event_time, VALUES(first_event_time)),
            last_event_time = GREATEST(last_event_time, VALUES(last_event_time)),
            viewed = GREATEST(viewed, VALUES(viewed)),
            carted = GREATEST(carted, VALUES(carted)),
            purchased = GREATEST(purchased, VALUES(purchased)),
            cart_events = cart_events + VALUES(cart_events),
            purchase_events = purchase_events + VALUES(purchase_events)
    """

    def process_session_batch(batch_df, bid):
        agg = batch_df.groupBy("user_session").agg(
            F.max("user_id").alias("user_id"),
            F.min("event_ts").alias("first_event_time"),
            F.max("event_ts").alias("last_event_time"),
            F.max(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("viewed"),
            F.max(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("carted"),
            F.max(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchased"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("cart_events"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_events"),
        )
        write_upsert(
            agg, bid, sess_sql,
            lambda r: (r.user_session, int(r.user_id) if r.user_id else None,
                       r.first_event_time, r.last_event_time,
                       int(r.viewed), int(r.carted), int(r.purchased),
                       int(r.cart_events), int(r.purchase_events)),
            "session_funnel", args.verbose
        )

    events.writeStream.outputMode("append").option(
        "checkpointLocation", checkpoint_uri("session_funnel")
    ).foreachBatch(process_session_batch).start()

    # 6. rejected_counts (stretch query from rejected-events)
    raw_rej = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic_rejected)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 5000)
        .load()
    )
    rej_df = (
        raw_rej.select(F.from_json(F.col("value").cast("string"), REJECTED_EVENT_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("proc_ts", F.current_timestamp())
        .groupBy(F.window("proc_ts", "1 minute"), F.coalesce(F.col("reject_reason"), F.lit("unknown")).alias("reject_reason"))
        .agg(F.count("*").alias("events"))
        .select(F.col("window.start").alias("window_start"), "reject_reason", "events")
    )
    rej_sql = """
        INSERT INTO rejected_counts (window_start, reject_reason, events)
        VALUES (%s, %s, %s)
        ON DUPLICATE KEY UPDATE events = VALUES(events)
    """
    rej_df.writeStream.outputMode("update").option(
        "checkpointLocation", checkpoint_uri("rejected_counts")
    ).foreachBatch(
        lambda df, bid: write_upsert(
            df, bid, rej_sql, lambda r: (r.window_start, r.reject_reason, int(r.events)),
            "rejected_counts", args.verbose
        )
    ).start()

    print("[spark] All 6 streaming queries started. Waiting for termination...")
    spark.streams.awaitAnyTermination()
    return 0


if __name__ == "__main__":
    sys.exit(main())
