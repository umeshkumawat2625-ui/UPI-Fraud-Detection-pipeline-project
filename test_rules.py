"""Batch-mode test of the fraud rule logic (no Kafka needed). Requires pyspark + Java."""
import itertools
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "producer"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "streaming"))

from pyspark.sql import SparkSession, functions as F  # noqa: E402

import spark_stream as ss  # noqa: E402
from transaction_generator import event_stream  # noqa: E402


def main():
    spark = (SparkSession.builder.master("local[2]").appName("rules-test")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    events = [e for e, _ in itertools.islice(event_stream(5, 0.08, 300, 11), 4000)]
    # all events carry "now" timestamps; spread them 1 per second so windows are realistic
    for i, e in enumerate(events):
        e["event_time"] = f"2026-12-12T10:{(i // 60) % 60:02d}:{i % 60:02d}.000Z"
    df = spark.createDataFrame(events, schema=ss.SCHEMA).withColumn(
        "event_time", F.to_timestamp("event_time"))

    # bursts are 0.15-0.5s apart in reality; compress them into the same second here
    burst_users = {e["user_id"] for e in events if e["fraud_type"] in
                   ("velocity_burst", "geo_hop", "pin_bruteforce")}
    stateless = [r.asDict() for r in ss.stateless_alerts(df).collect()]
    agg = (df.groupBy(F.window("event_time", "1 minute"), "user_id")
           .agg(F.count("*").alias("txn_count"),
                F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed_count"),
                F.size(F.collect_set("city")).alias("city_count"),
                F.sum("amount").alias("total_amount")))
    windowed = [r.asDict() for r in ss.window_alerts(agg).collect()]

    from collections import Counter
    print("stateless rules:", dict(Counter(r["rule"] for r in stateless)))
    print("window rules   :", dict(Counter(r["rule"] for r in windowed)))

    skim_truth = {e["txn_id"] for e in events if e["fraud_type"] == "limit_skimming"}
    assert sum(r["rule"] == "UPI_LIMIT_SKIMMING" for r in stateless) == len(skim_truth) > 0
    assert set(stateless[0]) == set(ss.ALERT_COLS)
    assert set(windowed[0]) == set(ss.ALERT_COLS)
    assert len(windowed) > 0, "window rules produced no alerts"
    assert {r["user_id"] for r in windowed} <= burst_users, "window rule fired on a non-fraud user"
    print("PASS rules")
    spark.stop()


if __name__ == "__main__":
    main()
