"""Spark Structured Streaming job: Kafka -> Delta Lake (bronze) + fraud rules -> PostgreSQL.

Three streaming queries run side by side:
  1. bronze   : every parsed transaction appended to a Delta table (replayable raw history)
  2. serving  : every transaction + stateless alerts (high value / limit skimming) into Postgres
  3. windows  : 1-minute per-user windowed aggregates -> velocity / geo-hopping / PIN brute-force alerts
"""
import os

from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import (BooleanType, DoubleType, StringType, StructField, StructType)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "upi_transactions")
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://localhost:5432/fraud")
PG_USER = os.getenv("PG_USER", "fraud")
PG_PASSWORD = os.getenv("PG_PASSWORD", "fraud")
DELTA_BASE = os.getenv("DELTA_BASE", "./data/delta")            # s3a://bucket/path also works
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE", "./data/checkpoints")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")

# ---- Rule thresholds (tune these!) ----
HIGH_VALUE = 50_000          # INR
LIMIT_SKIM = 95_000          # just under the Rs 1 lakh UPI limit
VELOCITY_MIN_TXNS = 6        # txns by one user in a 1 minute window
GEO_MIN_CITIES = 3           # distinct cities in a 1 minute window
PIN_MIN_FAILURES = 4         # FAILED txns in a 1 minute window

SCHEMA = StructType([
    StructField("txn_id", StringType()),
    StructField("event_time", StringType()),
    StructField("user_id", StringType()),
    StructField("payer_upi", StringType()),
    StructField("payee_upi", StringType()),
    StructField("merchant_name", StringType()),
    StructField("category", StringType()),
    StructField("amount", DoubleType()),
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("device_id", StringType()),
    StructField("app", StringType()),
    StructField("status", StringType()),
    StructField("is_fraud_label", BooleanType()),
    StructField("fraud_type", StringType()),
])

ALERT_COLS = ["alert_id", "user_id", "rule", "severity", "details", "amount", "alert_time"]


def build_spark() -> SparkSession:
    packages = [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        "io.delta:delta-spark_2.12:3.2.0",
        "org.postgresql:postgresql:42.7.3",
    ]
    if DELTA_BASE.startswith("s3a://"):
        packages.append("org.apache.hadoop:hadoop-aws:3.3.4")
    return (
        SparkSession.builder.appName("upi-fraud-streaming")
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def write_pg(df: DataFrame, table: str) -> None:
    (df.write.format("jdbc")
       .option("url", PG_URL).option("dbtable", table)
       .option("user", PG_USER).option("password", PG_PASSWORD)
       .option("driver", "org.postgresql.Driver")
       .mode("append").save())


def read_transactions(spark: SparkSession) -> DataFrame:
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", TOPIC)
           .option("startingOffsets", STARTING_OFFSETS)
           .option("failOnDataLoss", "false")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
               .select("e.*")
               .where(F.col("txn_id").isNotNull())            # drop malformed JSON
               .withColumn("event_time", F.to_timestamp("event_time")))


# ---------- query 2: transactions + stateless alerts ----------
def stateless_alerts(batch: DataFrame) -> DataFrame:
    hv = batch.where((F.col("status") == "SUCCESS") & (F.col("amount") >= HIGH_VALUE))
    skim = F.col("amount") >= LIMIT_SKIM
    return hv.select(
        F.expr("uuid()").alias("alert_id"),
        "user_id",
        F.when(skim, "UPI_LIMIT_SKIMMING").otherwise("HIGH_VALUE_TXN").alias("rule"),
        F.when(skim, "HIGH").otherwise("MEDIUM").alias("severity"),
        F.concat(F.lit("Rs "), F.format_number("amount", 2), F.lit(" to "),
                 F.col("merchant_name"), F.lit(" from "), F.col("city")).alias("details"),
        "amount",
        F.col("event_time").alias("alert_time"),
    )


def serve_batch(batch: DataFrame, batch_id: int) -> None:
    batch = batch.dropDuplicates(["txn_id"]).cache()
    write_pg(batch, "transactions")
    write_pg(stateless_alerts(batch), "fraud_alerts")
    batch.unpersist()


# ---------- query 3: windowed alerts ----------
def window_alerts(agg: DataFrame) -> DataFrame:
    base = agg.select("user_id", "txn_count", "failed_count", "city_count", "total_amount",
                      F.col("window.end").alias("alert_time"))

    def mk(cond, rule, severity, details):
        return (base.where(cond).select(
            F.expr("uuid()").alias("alert_id"), "user_id",
            F.lit(rule).alias("rule"), F.lit(severity).alias("severity"),
            details.alias("details"),
            F.col("total_amount").alias("amount"), "alert_time"))

    velocity = mk(F.col("txn_count") >= VELOCITY_MIN_TXNS, "VELOCITY_BURST", "HIGH",
                  F.concat(F.col("txn_count").cast("string"), F.lit(" txns in 1 minute")))
    geo = mk(F.col("city_count") >= GEO_MIN_CITIES, "GEO_HOPPING", "HIGH",
             F.concat(F.col("city_count").cast("string"), F.lit(" different cities in 1 minute")))
    pin = mk(F.col("failed_count") >= PIN_MIN_FAILURES, "PIN_BRUTEFORCE", "CRITICAL",
             F.concat(F.col("failed_count").cast("string"), F.lit(" failed attempts in 1 minute")))
    return velocity.unionByName(geo).unionByName(pin).select(*ALERT_COLS)


def serve_window_batch(agg: DataFrame, batch_id: int) -> None:
    alerts = window_alerts(agg)
    if not alerts.isEmpty():
        write_pg(alerts, "fraud_alerts")


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    txns = read_transactions(spark)

    bronze = (txns.withColumn("event_date", F.to_date("event_time"))
              .writeStream.format("delta").outputMode("append")
              .partitionBy("event_date")
              .option("checkpointLocation", f"{CHECKPOINT_BASE}/bronze")
              .trigger(processingTime="10 seconds")
              .start(f"{DELTA_BASE}/bronze_transactions"))

    serving = (txns.writeStream.foreachBatch(serve_batch)
               .option("checkpointLocation", f"{CHECKPOINT_BASE}/serving")
               .trigger(processingTime="5 seconds").start())

    agg = (txns.withWatermark("event_time", "30 seconds")
           .groupBy(F.window("event_time", "1 minute"), "user_id")
           .agg(F.count("*").alias("txn_count"),
                F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed_count"),
                F.size(F.collect_set("city")).alias("city_count"),
                F.sum("amount").alias("total_amount")))
    windows = (agg.writeStream.outputMode("append").foreachBatch(serve_window_batch)
               .option("checkpointLocation", f"{CHECKPOINT_BASE}/windows")
               .trigger(processingTime="10 seconds").start())

    print("Streaming queries started:", [q.name or q.id for q in (bronze, serving, windows)], flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
