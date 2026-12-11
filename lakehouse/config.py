"""Runtime configuration (environment variables) and the Spark session factory."""
from __future__ import annotations

import os
from dataclasses import dataclass

SPARK_VERSION = "4.0.1"
DELTA_PACKAGE = "io.delta:delta-spark_2.13:4.0.0"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VERSION}"
S3_PACKAGE = "org.apache.hadoop:hadoop-aws:3.4.1"


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    payments_topic: str = os.getenv("PAYMENTS_TOPIC", "payments")
    merchants_topic: str = os.getenv("MERCHANTS_TOPIC", "merchant_updates")
    lake: str = os.getenv("LAKE_PATH", "lake")                       # local path, or s3a://bucket/lake
    checkpoints: str = os.getenv("CHECKPOINT_PATH", "lake/_checkpoints")
    reference: str = os.getenv("REFERENCE_PATH", "data/reference")
    max_offsets_per_trigger: int = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000"))
    late_tolerance: str = os.getenv("WATERMARK", "30 minutes")         # how late an event may be and still count
    window_watermark: str = os.getenv("WINDOW_WATERMARK", "10 minutes")

    def table(self, layer: str, name: str) -> str:
        return f"{self.lake}/{layer}/{name}"

    def checkpoint(self, name: str) -> str:
        return f"{self.checkpoints}/{name}"


SETTINGS = Settings()


def spark_session(app: str = "payments-lakehouse", with_kafka: bool = True, with_delta: bool = True):
    """Local or cluster Spark with Delta Lake, the Kafka source and (for s3a:// paths) S3/MinIO access."""
    from pyspark.sql import SparkSession

    packages = []
    if with_delta:
        packages.append(DELTA_PACKAGE)
    if with_kafka:
        packages.append(KAFKA_PACKAGE)
    if SETTINGS.lake.startswith("s3a://"):
        packages.append(S3_PACKAGE)
    b = (SparkSession.builder.appName(app)
         .master(os.getenv("SPARK_MASTER", "local[*]"))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "8"))
         .config("spark.ui.enabled", os.getenv("SPARK_UI", "false"))
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"))
    if packages:
        b = b.config("spark.jars.packages", ",".join(packages))
    if with_delta:
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.databricks.delta.optimizeWrite.enabled", "true"))
    if SETTINGS.lake.startswith("s3a://"):
        b = (b.config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://localhost:9000"))
             .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", ""))
             .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", ""))
             .config("spark.hadoop.fs.s3a.path.style.access", os.getenv("S3_PATH_STYLE", "true"))
             .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
