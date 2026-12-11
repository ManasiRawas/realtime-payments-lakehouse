"""
Pure DataFrame transformations for each layer of the medallion architecture.
They work identically on streaming and batch DataFrames, so they are unit-tested
on small batch DataFrames and run unchanged in the streaming jobs.

bronze  raw Kafka records, parsed, with Kafka metadata; unparseable records -> quarantine
silver  typed, de-duplicated (event_id, within the watermark), validated, enriched
        with merchant attributes and USD amounts
gold    windowed business metrics (per minute, per merchant category and country)
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

PAYMENT_SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("event_time", StringType()),
    StructField("card_id", StringType()), StructField("customer_id", StringType()),
    StructField("merchant_id", StringType()), StructField("amount", DoubleType()),
    StructField("currency", StringType()), StructField("country", StringType()),
    StructField("card_country", StringType()), StructField("channel", StringType()), StructField("status", StringType()),
    StructField("device_id", StringType()), StructField("sim_label", StringType()),
])

MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType()), StructField("merchant_name", StringType()),
    StructField("category", StringType()), StructField("mcc", StringType()),
    StructField("risk_tier", StringType()), StructField("country", StringType()),
    StructField("updated_at", StringType()), StructField("op", StringType()),
])

REQUIRED = ["event_id", "event_time", "card_id", "merchant_id", "amount", "currency"]
CHANNELS = ["pos", "ecom", "contactless"]


# ---------------- bronze ----------------
def parse_kafka(raw: DataFrame) -> DataFrame:
    """Kafka records -> parsed columns + metadata. `_corrupt` marks records that are not valid payments."""
    value = F.col("value").cast("string")
    parsed = F.from_json(value, PAYMENT_SCHEMA, {"mode": "PERMISSIVE"})
    df = raw.select(
        value.alias("raw_value"),
        parsed.alias("p"),
        F.col("topic"), F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    ).select("raw_value", "p.*", "topic", "kafka_partition", "kafka_offset", "kafka_timestamp")
    missing = F.lit(False)
    for c in REQUIRED:
        missing = missing | F.col(c).isNull()
    return df.withColumn("_corrupt", missing).withColumn("ingested_at", F.current_timestamp())


def split_valid(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    return bronze.filter(~F.col("_corrupt")).drop("_corrupt"), bronze.filter(F.col("_corrupt")).drop("_corrupt")


# ---------------- silver ----------------
def quality_flags(df: DataFrame) -> Column:
    """Array of failed data-quality expectations for each row (empty array = clean)."""
    checks = {
        "amount_not_positive": F.col("amount") <= 0,
        "amount_too_large": F.col("amount_usd") > 50_000,
        "unknown_channel": ~F.col("channel").isin(CHANNELS),
        "unknown_status": ~F.col("status").isin("approved", "declined"),
        "unknown_merchant": F.col("category").isNull(),
        "unknown_currency": F.col("usd_rate").isNull(),
        "event_in_future": F.col("event_ts") > F.current_timestamp() + F.expr("INTERVAL 5 MINUTES"),
    }
    return F.filter(F.array(*[F.when(cond, F.lit(name)) for name, cond in checks.items()]), lambda x: x.isNotNull())


def to_silver(valid: DataFrame, merchants: DataFrame, fx: DataFrame, watermark: str = "30 minutes",
              dedupe: bool = True) -> DataFrame:
    df = (valid
          .withColumn("event_ts", F.to_timestamp("event_time"))
          .filter(F.col("event_ts").isNotNull()))
    if dedupe:
        # exactly-once results despite at-least-once delivery: drop re-sent events, keeping state only
        # for `watermark` so memory stays bounded
        df = (df.withWatermark("event_ts", watermark).dropDuplicatesWithinWatermark(["event_id"]) if df.isStreaming
              else df.dropDuplicates(["event_id"]))
    m = merchants.select("merchant_id", "merchant_name", "category", "mcc", "risk_tier",
                         F.col("country").alias("merchant_country"),
                         F.col("typical_ticket_usd").cast("double").alias("typical_ticket_usd"))
    df = (df.join(F.broadcast(m), "merchant_id", "left")
            .join(F.broadcast(fx), "currency", "left")
            .withColumn("amount_usd", F.round(F.col("amount") * F.col("usd_rate"), 2))
            .withColumn("is_cross_border", F.col("card_country") != F.col("merchant_country"))
            .withColumn("event_date", F.to_date("event_ts")))
    df = df.withColumn("dq_failures", quality_flags(df)).withColumn("is_valid", F.size("dq_failures") == 0)
    return df.select("event_id", "event_ts", "event_date", "card_id", "customer_id", "merchant_id", "merchant_name",
                     "category", "mcc", "risk_tier", "typical_ticket_usd", "country", "card_country", "channel", "status", "amount", "currency", "amount_usd",
                     "is_cross_border", "device_id", "is_valid", "dq_failures", "sim_label", "kafka_timestamp")


# ---------------- gold ----------------
def minute_metrics(silver: DataFrame, watermark: str = "10 minutes") -> DataFrame:
    """1-minute tumbling windows per category and country. Append mode: a window is final once the watermark passes it."""
    s = silver.filter("is_valid").withWatermark("event_ts", watermark)
    return (s.groupBy(F.window("event_ts", "1 minute").alias("w"), "category", "country")
             .agg(F.count("*").alias("transactions"),
                  F.round(F.sum("amount_usd"), 2).alias("volume_usd"),
                  F.round(F.avg("amount_usd"), 2).alias("avg_ticket_usd"),
                  F.sum(F.when(F.col("status") == "approved", 1).otherwise(0)).alias("approved"),
                  F.approx_count_distinct("card_id").alias("unique_cards"),
                  F.sum(F.when(F.col("is_cross_border"), 1).otherwise(0)).alias("cross_border"))
             .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "category", "country",
                     "transactions", "volume_usd", "avg_ticket_usd",
                     F.round(F.col("approved") / F.col("transactions"), 4).alias("approval_rate"),
                     "unique_cards", "cross_border"))


def merchant_baselines(silver: DataFrame) -> DataFrame:
    """Batch helper: typical ticket size per merchant category (median and p95), used by the dashboard."""
    return (silver.filter("is_valid").groupBy("category")
            .agg(F.expr("percentile_approx(amount_usd, 0.5)").alias("median_ticket_usd"),
                 F.expr("percentile_approx(amount_usd, 0.95)").alias("p95_ticket_usd"),
                 F.count("*").alias("transactions")))
