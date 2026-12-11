"""Scoring the fraud rules against the simulator's ground truth, plus pipeline health checks."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

RULE_LABEL = {"CARD_TESTING": "card_testing", "IMPOSSIBLE_TRAVEL": "impossible_travel", "HIGH_RISK_SPEND": "high_risk_spend"}


def score_rules(alerts: DataFrame, silver: DataFrame) -> list[dict]:
    """
    Precision: share of a rule's alerts that contain at least one event of the matching fraud pattern.
    Recall:    share of cards hit by that pattern that the rule flagged.
    """
    out = []
    for rule, label in RULE_LABEL.items():
        a = alerts.filter(F.col("rule") == rule)
        n = a.count()
        tp = a.filter(F.array_contains("sim_labels", label)).count()
        fraud_cards = silver.filter(F.col("sim_label") == label).select("card_id").distinct()
        caught = fraud_cards.join(a.select("card_id").distinct(), "card_id").count()
        total = fraud_cards.count()
        out.append({"rule": rule, "alerts": n, "precision": round(tp / n, 3) if n else None,
                    "recall": round(caught / total, 3) if total else None, "fraud_cards": total})
    return out


def pipeline_checks(bronze_count: int, quarantine_count: int, silver: DataFrame) -> dict:
    s = silver.agg(F.count("*").alias("rows"), F.countDistinct("event_id").alias("ids"),
                   F.sum(F.when(~F.col("is_valid"), 1).otherwise(0)).alias("invalid")).first()
    return {"bronze_rows": bronze_count, "quarantined": quarantine_count, "silver_rows": s["rows"],
            "silver_unique_event_ids": s["ids"], "silver_duplicates": s["rows"] - s["ids"],
            "dq_failed_rows": s["invalid"]}
