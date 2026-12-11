"""
After a run: verify the lake (assertions used by CI), score the fraud rules, show Delta
time travel, and export a compact gold snapshot (Delta tables) for the dashboard.

    python -m lakehouse.jobs.report --snapshot snapshot --assert
"""
from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse.config import SETTINGS as S
from lakehouse.config import spark_session
from lakehouse.quality import pipeline_checks, score_rules


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--snapshot", default="snapshot")
    ap.add_argument("--assert", dest="check", action="store_true")
    a = ap.parse_args()
    spark = spark_session("lakehouse-report", with_kafka=False)
    rd = lambda layer, n: spark.read.format("delta").load(S.table(layer, n))  # noqa: E731

    bronze, quarantine, silver = rd("bronze", "payments"), rd("bronze", "quarantine"), rd("silver", "payments")
    alerts, metrics, merchants = rd("gold", "fraud_alerts"), rd("gold", "minute_metrics"), rd("silver", "merchants")
    checks = pipeline_checks(bronze.count(), quarantine.count(), silver)
    rules = score_rules(alerts, silver)

    from delta.tables import DeltaTable

    hist = DeltaTable.forPath(spark, S.table("silver", "merchants")).history().select("version", "operation", "operationMetrics")
    versions = hist.count()
    v0_high = spark.read.format("delta").option("versionAsOf", 0).load(S.table("silver", "merchants")).filter("risk_tier='high'").count()
    now_high = merchants.filter("risk_tier='high'").count()
    merges = hist.filter("operation = 'MERGE'").count()
    checks.update({"merchant_table_versions": versions, "merchant_merges": merges,
                   "high_risk_merchants_v0": v0_high, "high_risk_merchants_now": now_high,
                   "gold_metric_windows": metrics.count(), "fraud_alerts": alerts.count()})
    print(json.dumps({"checks": checks, "rules": rules}, indent=2))

    if a.check:
        assert checks["silver_duplicates"] == 0, "duplicates leaked into silver"
        assert checks["quarantined"] > 0, "malformed messages were not quarantined"
        assert checks["dq_failed_rows"] > 0, "data-quality checks flagged nothing"
        assert checks["silver_rows"] >= 0.95 * checks["bronze_rows"], "silver lost too many rows"
        assert merges > 0, "merchant CDC MERGE never ran"
        for r in rules:
            assert r["alerts"] > 0, f"{r['rule']} produced no alerts"
            assert r["precision"] >= 0.6, f"{r['rule']} precision too low: {r['precision']}"
            assert r["recall"] >= 0.6, f"{r['rule']} recall too low: {r['recall']}"
        print("all assertions passed")

    out = Path(a.snapshot)
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    metrics.coalesce(1).write.format("delta").save(str(out / "minute_metrics"))
    (alerts.drop("sim_labels").coalesce(1).write.format("delta").save(str(out / "fraud_alerts")))
    (silver.groupBy("event_date", "category", "country", "channel", "status", "is_cross_border")
     .agg(F.count("*").alias("transactions"), F.round(F.sum("amount_usd"), 2).alias("volume_usd"))
     .coalesce(1).write.format("delta").save(str(out / "daily_summary")))
    (silver.filter("NOT is_valid").select(F.explode("dq_failures").alias("check")).groupBy("check").count()
     .coalesce(1).write.format("delta").save(str(out / "dq_failures")))
    (out / "run_summary.json").write_text(json.dumps({"checks": checks, "rules": rules}, indent=2, default=str))
    print(f"snapshot written to {out}/")


if __name__ == "__main__":
    main()
