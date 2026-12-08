import os
import glob
import sqlite3
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, sum as _sum, when, expr, coalesce, first
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Windows: Spark needs winutils.exe + hadoop.dll
WINUTILS_DIR = r"C:\Users\osama\Downloads\winutils-master\winutils-master\hadoop\bin"
if os.path.isdir(WINUTILS_DIR):
    os.environ["HADOOP_HOME"] = os.path.dirname(WINUTILS_DIR)
    os.environ["PATH"] = WINUTILS_DIR + os.pathsep + os.environ.get("PATH", "")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "ecommerce_analytics.db")
CHECKPOINT_PATH = os.path.join(BASE_DIR, "spark_checkpoint_sqlite").replace("\\", "/")

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS product_metrics (
    window_start TEXT,
    window_end TEXT,
    product TEXT,
    views INTEGER,
    cart_adds INTEGER,
    purchases INTEGER,
    abandoned_carts INTEGER,
    conversion_rate_pct REAL,
    total_revenue REAL,
    pipeline_stage TEXT,
    processed_at TEXT,
    source_system TEXT,
    PRIMARY KEY (window_start, product)
)
"""

with sqlite3.connect(DB_PATH) as conn:
    conn.execute(CREATE_TABLE_SQL)

# Kafka connector must match the Spark that actually runs (SPARK_HOME if set)
core_jar = glob.glob(os.path.join(os.environ.get("SPARK_HOME", ""), "jars", "spark-core_*.jar"))
spark_ver = core_jar[0].rsplit("-", 1)[1][:-4] if core_jar else pyspark.__version__
kafka_pkg = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{spark_ver}"

spark = (
    SparkSession.builder
    .appName("EcommerceRealTimeSQLite")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.memory", "512m")
    .config("spark.jars.packages", kafka_pkg)
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("item", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("timestamp", StringType(), True),
    StructField("pipeline_stage", StringType(), True),
    StructField("processed_at", StringType(), True),
    StructField("source_system", StringType(), True)
])

raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "cleaned_ecommerce_events")
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .option("maxOffsetsPerTrigger", 5000)
    .load()
)

events = (
    raw_stream
    .select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("product", coalesce(col("product"), col("product_name"), col("item")))
    .withColumn("event_time", col("timestamp").cast(TimestampType()))
)

metrics_df = (
    events
    .withWatermark("event_time", "1 minute")
    .groupBy(window(col("event_time"), "1 minute"), col("product"))
    .agg(
        count(when(col("event_type") == "view", 1)).alias("views"),
        count(when(col("event_type") == "add_to_cart", 1)).alias("cart_adds"),
        count(when(col("event_type") == "purchase", 1)).alias("purchases"),
        _sum(when(col("event_type") == "purchase", col("price")).otherwise(0.0)).alias("total_revenue"),
        first("pipeline_stage", ignorenulls=True).alias("pipeline_stage"),
        first("processed_at", ignorenulls=True).alias("processed_at"),
        first("source_system", ignorenulls=True).alias("source_system")
    )
    .withColumn("abandoned_carts", expr("GREATEST(cart_adds - purchases, 0)"))
    .withColumn("conversion_rate_pct", expr("CASE WHEN views > 0 THEN ROUND((purchases / views) * 100, 2) ELSE 0.0 END"))
    .select(
        col("window.start").cast("string").alias("window_start"),
        col("window.end").cast("string").alias("window_end"),
        "product",
        "views",
        "cart_adds",
        "purchases",
        "abandoned_carts",
        "conversion_rate_pct",
        "total_revenue",
        "pipeline_stage",
        "processed_at",
        "source_system"
    )
)

def save_to_sql(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(CREATE_TABLE_SQL)
        conn.executemany(
            """
            INSERT OR REPLACE INTO product_metrics (
                window_start, window_end, product, views, cart_adds,
                purchases, abandoned_carts, conversion_rate_pct, total_revenue,
                pipeline_stage, processed_at, source_system
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    r["window_start"], r["window_end"], r["product"],
                    r["views"], r["cart_adds"], r["purchases"],
                    r["abandoned_carts"], r["conversion_rate_pct"], r["total_revenue"],
                    r["pipeline_stage"], r["processed_at"], r["source_system"]
                )
                for r in rows
            ]
        )
    print(f"Batch {batch_id}: Saved {len(rows)} rows to SQLite.")
    batch_df.show(truncate=False)

query = (
    metrics_df.writeStream
    .outputMode("update")
    .foreachBatch(save_to_sql)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="15 seconds")
    .start()
)

query.awaitTermination()