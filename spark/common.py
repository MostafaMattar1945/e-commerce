"""
Shared Spark & MySQL helpers for Real-time E-commerce Streaming Analytics.

Purpose: Provides SparkSession factory (with Kafka package + Ivy cache),
         explicit JSON schemas, and idempotent MySQL foreachBatch upsert helper.
Inputs:  .env (MYSQL_*, KAFKA_BOOTSTRAP), .tools/ivy cache directory.
Outputs: SparkSession and write_upsert() helper.
"""

import os
import time
from pathlib import Path
from typing import Callable, Iterable, Tuple

import pymysql
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

load_dotenv()

REPO_ROOT = Path(__file__).resolve().parent.parent
IVY_DIR = (REPO_ROOT / ".tools" / "ivy").as_posix()
CHECKPOINT_ROOT = REPO_ROOT / ".data" / "checkpoints"

CLEAN_EVENT_SCHEMA = StructType([
    StructField("event_time", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", LongType(), True),
    StructField("category_id", LongType(), True),
    StructField("category_code", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("user_id", LongType(), True),
    StructField("user_session", StringType(), True),
    StructField("processed_at", StringType(), True),
])

REJECTED_EVENT_SCHEMA = StructType([
    StructField("event_time", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("reject_reason", StringType(), True),
])


def get_spark_session(app_name: str = "EcomRealTimeAnalytics") -> SparkSession:
    """Create a local[*] SparkSession with Kafka connector and UTC timezone."""
    import pyspark

    spark_ver = pyspark.__version__
    kafka_pkg = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{spark_ver}"

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", kafka_pkg)
        .config("spark.jars.ivy", IVY_DIR)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def checkpoint_uri(query_name: str) -> str:
    """Return a file:/// URI for per-query Spark checkpoints (Windows-safe)."""
    path = CHECKPOINT_ROOT / query_name
    path.mkdir(parents=True, exist_ok=True)
    return path.as_uri()


def get_mysql_conn():
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MYSQL_PORT", "3307")),
        user=os.getenv("MYSQL_USER", "bigdata"),
        password=os.getenv("MYSQL_PASSWORD", "ChangeMe"),
        database=os.getenv("MYSQL_DB", "ecom_rt"),
        autocommit=False,
    )


def write_upsert(
    batch_df: DataFrame,
    batch_id: int,
    sql: str,
    row_mapper: Callable,
    query_name: str,
    verbose: bool = False,
) -> None:
    """Collect a small aggregated micro-batch and upsert into MySQL via executemany."""
    t0 = time.time()
    rows = batch_df.collect()
    if not rows:
        return

    params: Iterable[Tuple] = [row_mapper(r) for r in rows]
    conn = get_mysql_conn()
    try:
        with conn.cursor() as cur:
            cur.executemany(sql, params)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    if verbose:
        dt = time.time() - t0
        print(f"[{query_name}] batch={batch_id} rows={len(rows)} ({dt:.2f}s)")
