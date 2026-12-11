"""Spark tests: bronze parsing, silver dedupe/validation/enrichment, gold windows, and the stateful rules
running as a real Structured Streaming query (file source standing in for Kafka)."""
import json
import os
from datetime import datetime, timedelta, timezone

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse.fraud import high_risk_spend, stateful_alerts  # noqa: E402
from lakehouse.quality import score_rules  # noqa: E402
from lakehouse.transforms import minute_metrics, parse_kafka, split_valid, to_silver  # noqa: E402
from producer.simulator import Simulator, build_reference  # noqa: E402

T0 = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("tests").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def ref(spark):
    merchants, _ = build_reference()
    m = spark.createDataFrame(merchants)
    fx = spark.createDataFrame([("USD", 1.0), ("GBP", 1.27), ("EUR", 1.09), ("INR", 0.012), ("SGD", 0.74),
                                ("BRL", 0.18), ("AED", 0.27)], "currency string, usd_rate double")
    return m, fx


def _kafka_frame(spark, messages):
    return spark.createDataFrame([(m.encode(), "payments", 0, i, T0) for i, m in enumerate(messages)],
                                 "value binary, topic string, partition int, offset long, timestamp timestamp")


def _msg(**over):
    d = {"event_id": "e1", "event_time": "2026-12-01T12:00:00.000Z", "card_id": "c1", "customer_id": "u1",
         "merchant_id": "M1000", "amount": 10.0, "currency": "BRL", "country": "BR", "card_country": "GB", "channel": "pos",
         "status": "approved", "device_id": "d", "sim_label": "legit"}
    d.update(over)
    return json.dumps(d)


def test_bronze_quarantines_malformed(spark):
    raw = _kafka_frame(spark, [_msg(), '{"event_id": "broken"', _msg(event_id="e2", amount="abc"), "not json"])
    valid, bad = split_valid(parse_kafka(raw))
    assert valid.count() == 1 and bad.count() == 3
    assert set(valid.columns) >= {"kafka_offset", "kafka_partition", "ingested_at", "event_id"}


def test_silver_dedupes_validates_and_enriches(spark, ref):
    m, fx = ref
    msgs = [_msg(), _msg(), _msg(event_id="e2", amount=-5.0), _msg(event_id="e3", merchant_id="M9999"),
            _msg(event_id="e4", channel="fax"), _msg(event_id="e5", currency="XYZ")]
    valid, _ = split_valid(parse_kafka(_kafka_frame(spark, msgs)))
    s = {r.event_id: r for r in to_silver(valid, m, fx).collect()}
    assert len(s) == 5, "the duplicate e1 must be dropped"
    assert s["e1"].is_valid and s["e1"].amount_usd == pytest.approx(1.8) and s["e1"].category is not None
    assert s["e1"].is_cross_border, "GB-issued card at a BR merchant is cross-border"
    assert "amount_not_positive" in s["e2"].dq_failures
    assert "unknown_merchant" in s["e3"].dq_failures
    assert "unknown_channel" in s["e4"].dq_failures
    assert "unknown_currency" in s["e5"].dq_failures


def test_gold_minute_windows(spark, ref):
    m, fx = ref
    msgs = [_msg(event_id=f"e{i}", event_time=(T0 + timedelta(seconds=20 * i)).isoformat().replace("+00:00", "Z"),
                 card_id=f"c{i % 2}") for i in range(6)]
    valid, _ = split_valid(parse_kafka(_kafka_frame(spark, msgs)))
    g = minute_metrics(to_silver(valid, m, fx)).orderBy("window_start").collect()
    assert [r.transactions for r in g] == [3, 3]
    assert g[0].unique_cards == 2 and g[0].approval_rate == 1.0


def test_streaming_end_to_end_detects_fraud(spark, ref, tmp_path):
    """Simulated stream -> silver -> stateful fraud query in micro-batches; rules scored against ground truth."""
    m, fx = ref
    sim = Simulator(seed=21, start=T0)
    msgs = [x for _ in range(9000) for x in sim.next_batch()]
    src = tmp_path / "in"
    src.mkdir()
    for i in range(3):  # three files = three micro-batches, so state must carry across batches
        (src / f"p{i}.txt").write_text("\n".join(msgs[i::3]))
    raw = (spark.readStream.option("maxFilesPerTrigger", 1).text(str(src))
           .select(F.col("value").cast("binary").alias("value"), F.lit("payments").alias("topic"),
                   F.lit(0).alias("partition"), F.lit(0).cast("long").alias("offset"), F.lit(T0).alias("timestamp")))
    valid, _ = split_valid(parse_kafka(raw))
    silver = to_silver(valid, m, fx, watermark="24 hours")
    q = (silver.writeStream.format("parquet").option("path", str(tmp_path / "silver"))
         .option("checkpointLocation", str(tmp_path / "c1")).trigger(availableNow=True).start())
    q.awaitTermination()
    s_batch = spark.read.parquet(str(tmp_path / "silver"))
    assert s_batch.count() == s_batch.select("event_id").distinct().count()

    s_stream = spark.readStream.schema(s_batch.schema).option("maxFilesPerTrigger", 1).parquet(str(tmp_path / "silver"))
    q2 = (stateful_alerts(s_stream, "24 hours").writeStream.format("memory").queryName("alerts_test")
          .outputMode("append").option("checkpointLocation", str(tmp_path / "c2")).trigger(availableNow=True).start())
    q2.awaitTermination()
    alerts = spark.table("alerts_test").unionByName(high_risk_spend(s_batch))
    scores = {r["rule"]: r for r in score_rules(alerts, s_batch)}
    for rule, r in scores.items():
        assert r["alerts"] > 0, rule
        assert r["precision"] >= 0.6, (rule, r)
        assert r["recall"] >= 0.6, (rule, r)
    os.environ["LAST_RULE_SCORES"] = json.dumps(scores)
