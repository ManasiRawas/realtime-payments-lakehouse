"""Fast tests with no Spark: the event simulator and the per-card fraud state machine."""
import collections
import json
from datetime import datetime, timedelta, timezone

import pandas as pd

from lakehouse.fraud import detect_card_patterns
from producer.simulator import Simulator

T0 = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


def _events(rows):
    return pd.DataFrame([{"event_id": f"e{i}", "event_ts": T0 + timedelta(seconds=s), "amount_usd": amt, "channel": ch,
                          "country": c, "sim_label": "x"} for i, (s, amt, ch, c) in enumerate(rows)])


def test_simulator_injects_realistic_mess():
    sim = Simulator(seed=3, start=T0)
    msgs = [m for _ in range(6000) for m in sim.next_batch()]
    parsed, broken = [], 0
    for m in msgs:
        try:
            d = json.loads(m)
            parsed.append(d) if "event_time" in d else None
            broken += "event_time" not in d
        except json.JSONDecodeError:
            broken += 1
    ids = collections.Counter(d["event_id"] for d in parsed)
    labels = collections.Counter(d["sim_label"] for d in parsed)
    assert broken > 0, "expected some malformed messages"
    assert any(v > 1 for v in ids.values()), "expected duplicate deliveries"
    times = [d["event_time"] for d in parsed]
    assert any(b < a for a, b in zip(times, times[1:])), "expected out-of-order (late) events"
    assert labels["card_testing"] > 0 and labels["legit"] > 0.9 * len(parsed)
    assert all(d["amount"] != 0 for d in parsed)


def test_simulator_is_deterministic():
    a, b = Simulator(seed=5, start=T0), Simulator(seed=5, start=T0)
    assert [a.next_batch() for _ in range(50)] == [b.next_batch() for _ in range(50)]


def test_card_testing_alerts_once_per_burst():
    ev = _events([(i * 10, 1.5, "ecom", "US") for i in range(8)])
    alerts, _ = detect_card_patterns("c1", ev, None)
    assert [a["rule"] for a in alerts] == ["CARD_TESTING"]
    assert len(alerts[0]["event_ids"]) == 5


def test_card_testing_ignores_spread_out_or_large_charges():
    spread = _events([(i * 120, 1.5, "ecom", "US") for i in range(6)])     # 2 minutes apart
    large = _events([(i * 10, 40.0, "ecom", "US") for i in range(6)])      # not "small"
    pos = _events([(i * 10, 1.5, "pos", "US") for i in range(6)])          # card present
    for ev in (spread, large, pos):
        assert not [a for a in detect_card_patterns("c", ev, None)[0] if a["rule"] == "CARD_TESTING"]


def test_impossible_travel_card_present_only():
    alerts, _ = detect_card_patterns("c", _events([(0, 50, "pos", "GB"), (300, 400, "contactless", "BR")]), None)
    assert [a["rule"] for a in alerts] == ["IMPOSSIBLE_TRAVEL"]
    assert "GB -> BR" in alerts[0]["detail"]
    online, _ = detect_card_patterns("c", _events([(0, 50, "pos", "GB"), (300, 400, "ecom", "BR")]), None)
    assert online == []
    slow, _ = detect_card_patterns("c", _events([(0, 50, "pos", "GB"), (3 * 3600, 400, "pos", "BR")]), None)
    assert slow == []


def test_state_carries_across_micro_batches_and_out_of_order_input():
    first = _events([(0, 1, "ecom", "US"), (10, 1, "ecom", "US"), (20, 1, "ecom", "US")])
    alerts, state = detect_card_patterns("c", first, None)
    assert alerts == []
    second = _events([(40, 1, "ecom", "US"), (30, 1, "ecom", "US")])       # arrives later, out of order
    alerts, state = detect_card_patterns("c", second, state)
    assert [a["rule"] for a in alerts] == ["CARD_TESTING"]
    travel, _ = detect_card_patterns("c", _events([(0, 1, "pos", "US")]).assign(event_ts=T0 + timedelta(minutes=5),
                                                                             country="IN"), {**state, "last_country": "US",
                                                                                             "last_ts": T0.timestamp(),
                                                                                             "last_id": "p", "last_label": "x"})
    assert [a["rule"] for a in travel] == ["IMPOSSIBLE_TRAVEL"]
