"""
Streaming jobs. Each layer is its own Structured Streaming query with its own checkpoint,
so layers can be restarted, replayed or scaled independently.

    python -m lakehouse.jobs.pipeline bootstrap            # create the merchant dimension from reference data
    python -m lakehouse.jobs.pipeline run                  # all streams, continuously (Ctrl+C to stop)
    python -m lakehouse.jobs.pipeline run --available-now  # process everything in Kafka, then stop (CI / backfill)
    python -m lakehouse.jobs.pipeline maintain             # OPTIMIZE + ZORDER, VACUUM, table history

Kafka -> bronze/payments (+ bronze/quarantine)
      -> silver/payments  (dedupe, validate, enrich with silver/merchants)
      -> gold/minute_metrics, gold/fraud_alerts
Kafka merchant_updates -> MERGE into silver/merchants (SCD type 1 upsert)
"""
from __future__ import annotations

import argparse
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import SETTINGS as S
from lakehouse.config import spark_session
from lakehouse.fraud import ALERT_SCHEMA, high_risk_spend, stateful_alerts
from lakehouse.transforms import MERCHANT_SCHEMA, minute_metrics, parse_kafka, split_valid, to_silver


def _kafka(spark: SparkSession, topic: str) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", S.kafka_bootstrap)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", S.max_offsets_per_trigger)
            .load())


def _write(df: DataFrame, table: str, name: str, available_now: bool, mode: str = "append", partition: str | None = None):
    w = (df.writeStream.format("delta").outputMode(mode).queryName(name)
         .option("checkpointLocation", S.checkpoint(name)))
    if partition:
        w = w.partitionBy(partition)
    w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime="10 seconds")
    return w.start(table)


def bootstrap(spark: SparkSession) -> None:
    from delta.tables import DeltaTable

    # gold/fraud_alerts has two concurrent writers; create it up front so they never race to create the table
    alerts = S.table("gold", "fraud_alerts")
    if not DeltaTable.isDeltaTable(spark, alerts):
        spark.createDataFrame([], f"{ALERT_SCHEMA}, detected_at timestamp").write.format("delta").save(alerts)
    path = S.table("silver", "merchants")
    if DeltaTable.isDeltaTable(spark, path):
        return
    (spark.read.option("header", True).csv(f"{S.reference}/merchants.csv")
     .withColumn("typical_ticket_usd", F.col("typical_ticket_usd").cast("double"))
     .withColumn("updated_at", F.timestamp_seconds(F.lit(0)))
     .write.format("delta").mode("overwrite").save(path))
    (spark.read.option("header", True).option("inferSchema", True).csv(f"{S.reference}/fx_rates.csv")
     .write.format("delta").mode("overwrite").save(S.table("silver", "fx_rates")))
    print("bootstrapped silver/merchants and silver/fx_rates")


def upsert_merchants(batch: DataFrame, batch_id: int) -> None:
    """foreachBatch: idempotent MERGE of merchant change events (latest change per merchant wins)."""
    from delta.tables import DeltaTable
    from pyspark.sql.window import Window

    spark = batch.sparkSession
    changes = (batch.select(F.from_json(F.col("value").cast("string"), MERCHANT_SCHEMA).alias("m")).select("m.*")
               .filter(F.col("merchant_id").isNotNull())
               .withColumn("updated_at", F.to_timestamp("updated_at"))
               .withColumn("rn", F.row_number().over(Window.partitionBy("merchant_id").orderBy(F.col("updated_at").desc())))
               .filter("rn = 1").drop("rn", "op"))
    if changes.isEmpty():
        return
    target = DeltaTable.forPath(spark, S.table("silver", "merchants"))
    (target.alias("t").merge(changes.alias("c"), "t.merchant_id = c.merchant_id")
     .whenMatchedUpdate(condition="c.updated_at > t.updated_at",   # ignore out-of-order, older changes
                        set={"merchant_name": "c.merchant_name", "category": "c.category", "mcc": "c.mcc",
                             "risk_tier": "c.risk_tier", "country": "c.country", "updated_at": "c.updated_at"})
     .whenNotMatchedInsert(values={"merchant_id": "c.merchant_id", "merchant_name": "c.merchant_name",
                                   "category": "c.category", "mcc": "c.mcc", "risk_tier": "c.risk_tier",
                                   "country": "c.country", "typical_ticket_usd": "CAST(NULL AS DOUBLE)",
                                   "updated_at": "c.updated_at"})
     .execute())


def run(available_now: bool) -> None:
    spark = spark_session("payments-lakehouse")
    bootstrap(spark)

    # bronze: raw, append-only, replayable
    bronze = parse_kafka(_kafka(spark, S.payments_topic))
    valid, corrupt = split_valid(bronze)
    queries = [
        _write(valid.withColumn("ingest_date", F.to_date("kafka_timestamp")), S.table("bronze", "payments"),
               "bronze_payments", available_now, partition="ingest_date"),
        _write(corrupt.select("raw_value", "topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "ingested_at"),
               S.table("bronze", "quarantine"), "bronze_quarantine", available_now),
    ]
    mq = (_kafka(spark, S.merchants_topic).writeStream.queryName("merchant_cdc")
          .option("checkpointLocation", S.checkpoint("merchant_cdc")).foreachBatch(upsert_merchants))
    queries.append((mq.trigger(availableNow=True) if available_now else mq.trigger(processingTime="30 seconds")).start())
    if available_now:  # in a bounded run, finish each layer before the next reads it
        for q in queries:
            q.awaitTermination()
        queries = []

    # silver: stream-static joins re-read the latest merchant dimension version every micro-batch
    merchants = spark.read.format("delta").load(S.table("silver", "merchants"))
    fx = spark.read.format("delta").load(S.table("silver", "fx_rates"))
    silver = to_silver(spark.readStream.format("delta").load(S.table("bronze", "payments")), merchants, fx, S.late_tolerance)
    queries.append(_write(silver, S.table("silver", "payments"), "silver_payments", available_now, partition="event_date"))
    if available_now:
        queries[-1].awaitTermination()
        queries = []

    # gold
    s_stream = spark.readStream.format("delta").load(S.table("silver", "payments"))
    queries.append(_write(minute_metrics(s_stream, S.window_watermark), S.table("gold", "minute_metrics"),
                          "gold_minute_metrics", available_now))
    # two independent queries appending to one Delta table: blind appends never conflict
    for name, alerts in [("gold_alerts_stateful", stateful_alerts(s_stream, S.window_watermark)),
                         ("gold_alerts_high_risk", high_risk_spend(s_stream))]:
        queries.append(_write(alerts.withColumn("detected_at", F.current_timestamp()), S.table("gold", "fraud_alerts"),
                              name, available_now))

    try:
        if available_now:
            for q in queries:
                q.awaitTermination()
        else:
            while any(q.isActive for q in queries):
                for q in queries:
                    if q.exception():
                        raise q.exception()
                time.sleep(10)
    finally:
        for q in spark.streams.active:
            q.stop()


def maintain(retain_hours: int = 168) -> None:
    from delta.tables import DeltaTable

    spark = spark_session("lakehouse-maintenance", with_kafka=False)
    for layer, name, zorder in [("bronze", "payments", None), ("silver", "payments", "card_id"),
                                ("gold", "minute_metrics", None), ("gold", "fraud_alerts", "card_id")]:
        path = S.table(layer, name)
        if not DeltaTable.isDeltaTable(spark, path):
            continue
        t = DeltaTable.forPath(spark, path)
        (t.optimize().executeZOrderBy(zorder) if zorder else t.optimize().executeCompaction())
        t.vacuum(retain_hours)
        last = t.history(1).select("version", "operation").first()
        print(f"{layer}/{name}: version {last['version']} after {last['operation']}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["bootstrap", "run", "maintain"])
    ap.add_argument("--available-now", action="store_true")
    a = ap.parse_args()
    if a.command == "bootstrap":
        bootstrap(spark_session("bootstrap", with_kafka=False))
    elif a.command == "run":
        run(a.available_now)
    else:
        maintain()


if __name__ == "__main__":
    main()
