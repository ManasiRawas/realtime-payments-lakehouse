"""
Real-time fraud rules.

Stateful rules run per card with `applyInPandasWithState` (arbitrary stateful
processing in PySpark). State per card: recent event times and amounts, and the last
seen country/time. It is kept only as long as needed (event-time timeout), so state
stays small however long the stream runs.

  CARD_TESTING      >= 5 small (< $5) e-commerce charges on one card within 3 minutes
  IMPOSSIBLE_TRAVEL card-present payments (pos/contactless) in two countries within 30 minutes
  HIGH_RISK_SPEND   stateless: a high-risk merchant and an amount >= 7x that merchant's typical ticket

`detect_card_patterns` is plain pandas, so it is unit-tested without Spark.
"""
from __future__ import annotations

from typing import Iterator

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

TESTING_WINDOW_S = 180
TESTING_MAX_AMOUNT = 5.0
TESTING_MIN_COUNT = 5
TRAVEL_WINDOW_S = 1800
STATE_TTL_S = 3600
HIGH_RISK_MULTIPLE = 7.0
CARD_PRESENT = ("pos", "contactless")

ALERT_SCHEMA = ("card_id string, alert_ts timestamp, rule string, detail string, "
                "event_ids array<string>, amount_usd double, sim_labels array<string>")
STATE_SCHEMA = "small_ts array<double>, small_ids array<string>, small_labels array<string>, last_country string, last_ts double, last_id string, last_label string"


def detect_card_patterns(card_id: str, events: pd.DataFrame, state: dict | None) -> tuple[list[dict], dict]:
    """
    Pure function: given a card's new events (any order) and its previous state, return alerts and the new state.
    events columns: event_id, event_ts (datetime64[ns, UTC] or naive UTC), amount_usd, channel, country, sim_label
    """
    st = state or {"small_ts": [], "small_ids": [], "small_labels": [], "last_country": None, "last_ts": None,
                   "last_id": None, "last_label": None}
    alerts = []
    for e in events.sort_values("event_ts").itertuples(index=False):
        ts = pd.Timestamp(e.event_ts).timestamp()
        # --- card testing: sliding 3-minute window of small e-commerce charges
        if e.channel == "ecom" and e.amount_usd < TESTING_MAX_AMOUNT:
            keep = [i for i, t in enumerate(st["small_ts"]) if ts - t <= TESTING_WINDOW_S]
            st["small_ts"] = [st["small_ts"][i] for i in keep] + [ts]
            st["small_ids"] = [st["small_ids"][i] for i in keep] + [e.event_id]
            st["small_labels"] = [st["small_labels"][i] for i in keep] + [e.sim_label]
            if len(st["small_ts"]) == TESTING_MIN_COUNT:      # alert once per burst
                alerts.append({"card_id": card_id, "alert_ts": pd.Timestamp(e.event_ts), "rule": "CARD_TESTING",
                               "detail": f"{TESTING_MIN_COUNT} small e-commerce charges within {TESTING_WINDOW_S // 60} minutes",
                               "event_ids": list(st["small_ids"]), "amount_usd": float(e.amount_usd),
                               "sim_labels": list(st["small_labels"])})
        # --- impossible travel: card physically present in two countries faster than travel allows
        if e.channel not in CARD_PRESENT:
            continue
        if st["last_country"] and e.country != st["last_country"] and abs(ts - st["last_ts"]) <= TRAVEL_WINDOW_S:
            # abs(): the earlier payment can arrive in a later micro-batch (late data) and still counts
            mins = abs(ts - st["last_ts"]) / 60
            alerts.append({"card_id": card_id, "alert_ts": pd.Timestamp(e.event_ts), "rule": "IMPOSSIBLE_TRAVEL",
                           "detail": f"{st['last_country']} -> {e.country} in {mins:.0f} min",
                           "event_ids": [st["last_id"], e.event_id], "amount_usd": float(e.amount_usd),
                           "sim_labels": [st["last_label"], e.sim_label]})
        if st["last_ts"] is None or ts >= st["last_ts"]:
            st.update(last_country=e.country, last_ts=ts, last_id=e.event_id, last_label=e.sim_label)
    return alerts, st


def _stateful(key: tuple, pdfs: Iterator[pd.DataFrame], state: GroupState) -> Iterator[pd.DataFrame]:
    (card_id,) = key
    if state.hasTimedOut:
        state.remove()
        return
    prev = None
    if state.exists:
        small_ts, small_ids, small_labels, last_country, last_ts, last_id, last_label = state.get
        prev = {"small_ts": list(small_ts or []), "small_ids": list(small_ids or []), "small_labels": list(small_labels or []),
                "last_country": last_country, "last_ts": last_ts, "last_id": last_id, "last_label": last_label}
    events = pd.concat(list(pdfs), ignore_index=True)
    alerts, st = detect_card_patterns(card_id, events, prev)
    state.update((st["small_ts"], st["small_ids"], st["small_labels"], st["last_country"], st["last_ts"],
                  st["last_id"], st["last_label"]))
    latest = max([t for t in [st["last_ts"], *st["small_ts"]] if t is not None],
                 default=pd.Timestamp(events["event_ts"].max()).timestamp())
    # a late event can make `latest` older than the watermark; Spark rejects a timeout behind the watermark
    timeout_ms = max(int((latest + STATE_TTL_S) * 1000), state.getCurrentWatermarkMs() + 60_000)
    state.setTimeoutTimestamp(timeout_ms)
    if alerts:
        yield pd.DataFrame(alerts)


def stateful_alerts(silver: DataFrame, watermark: str = "10 minutes") -> DataFrame:
    s = (silver.filter("is_valid")
         .select("card_id", "event_id", "event_ts", "amount_usd", "channel", "country", "sim_label")
         .withWatermark("event_ts", watermark))
    return s.groupBy("card_id").applyInPandasWithState(
        _stateful, outputStructType=ALERT_SCHEMA, stateStructType=STATE_SCHEMA,
        outputMode="append", timeoutConf=GroupStateTimeout.EventTimeTimeout)


def high_risk_spend(silver: DataFrame) -> DataFrame:
    return (silver.filter("is_valid AND risk_tier = 'high'")
            .filter(F.col("amount_usd") >= HIGH_RISK_MULTIPLE * F.col("typical_ticket_usd"))
            .select("card_id", F.col("event_ts").alias("alert_ts"), F.lit("HIGH_RISK_SPEND").alias("rule"),
                    F.concat(F.lit("$"), F.format_number("amount_usd", 0), F.lit(" at "), F.col("category"), F.lit(" ("),
                             F.round(F.col("amount_usd") / F.col("typical_ticket_usd"), 1).cast("string"), F.lit("x typical)")).alias("detail"),
                    F.array("event_id").alias("event_ids"), "amount_usd", F.array("sim_label").alias("sim_labels")))
