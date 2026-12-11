"""
Card-payment event simulator.

Generates a realistic stream of card authorisations and publishes it to Kafka
(topic `payments`), plus merchant change events (topic `merchant_updates`).

Real-world messiness is injected on purpose, because handling it is the job:
  * late events      - ~3% arrive 1-20 minutes after they happened
  * duplicates       - ~2% are re-sent (same event_id)
  * malformed events - ~0.5% are broken JSON or miss required fields
Fraud patterns (with a ground-truth label used ONLY to score the detection rules):
  * card testing     - a burst of small e-commerce charges on one card within ~2 minutes
  * impossible travel- the same card used in two countries minutes apart
  * high-risk spend  - an unusually large amount at a high-risk merchant category

    python -m producer.simulator --events 20000 --rate 0          # as fast as possible
    python -m producer.simulator --events 0 --rate 50              # endless, 50 events/s
    python -m producer.simulator --events 5000 --to-file out.jsonl # no Kafka (tests)
"""
from __future__ import annotations

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

REF = Path(__file__).resolve().parents[1] / "data" / "reference"
COUNTRIES = {"US": 0.30, "GB": 0.14, "DE": 0.12, "IN": 0.14, "FR": 0.08, "SG": 0.06, "BR": 0.06, "AE": 0.04, "NL": 0.06}
CURRENCY = {"US": "USD", "GB": "GBP", "DE": "EUR", "IN": "INR", "FR": "EUR", "SG": "SGD", "BR": "BRL", "AE": "AED", "NL": "EUR"}
CATEGORIES = {  # mcc, typical amount (USD), risk
    "Grocery": ("5411", 45, "low"), "Restaurants": ("5812", 35, "low"), "Fuel": ("5541", 55, "low"),
    "Electronics": ("5732", 280, "high"), "Travel": ("4722", 600, "medium"), "Digital goods": ("5815", 15, "high"),
    "Fashion": ("5651", 90, "medium"), "Jewellery": ("5944", 900, "high"), "Pharmacy": ("5912", 30, "low"),
    "Gaming": ("7995", 60, "high"),
}
FX_TO_USD = {"USD": 1.0, "GBP": 1.27, "EUR": 1.09, "INR": 0.012, "SGD": 0.74, "BRL": 0.18, "AED": 0.27}


def build_reference(seed: int = 11, n_merchants: int = 400, n_cards: int = 6000) -> tuple[list[dict], list[dict]]:
    rnd = random.Random(seed)
    merchants = []
    for i in range(n_merchants):
        cat = rnd.choice(list(CATEGORIES))
        mcc, _, risk = CATEGORIES[cat]
        country = rnd.choices(list(COUNTRIES), weights=list(COUNTRIES.values()))[0]
        typical = CATEGORIES[cat][1]
        merchants.append({"merchant_id": f"M{1000 + i}", "merchant_name": f"{rnd.choice(['Blue', 'Swift', 'Prime', 'Urban', 'Nova', 'Golden'])} "
                          f"{cat.split()[0]} {i}", "category": cat, "mcc": mcc, "risk_tier": risk, "country": country,
                          "typical_ticket_usd": typical})
    cards = []
    for i in range(n_cards):
        home = rnd.choices(list(COUNTRIES), weights=list(COUNTRIES.values()))[0]
        cards.append({"card_id": f"card_{uuid.UUID(int=rnd.getrandbits(128)).hex[:16]}", "customer_id": f"CU{50000 + i}", "home_country": home})
    return merchants, cards


def write_reference() -> None:
    import csv

    merchants, _ = build_reference()
    REF.mkdir(parents=True, exist_ok=True)
    with open(REF / "merchants.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(merchants[0]))
        w.writeheader()
        w.writerows(merchants)
    with open(REF / "fx_rates.csv", "w") as f:
        f.write("currency,usd_rate\n" + "".join(f"{c},{r}\n" for c, r in FX_TO_USD.items()))


class Simulator:
    def __init__(self, seed: int = 7, start: datetime | None = None):
        self.rnd = random.Random(seed)
        self.merchants, self.cards = build_reference()
        self.by_country = {}
        for m in self.merchants:
            self.by_country.setdefault(m["country"], []).append(m)
        # historical replay starts in the past so that no event is "in the future"; live mode follows the wall clock
        self.live = False
        self.clock = start or datetime.now(timezone.utc).replace(microsecond=0) - timedelta(hours=3)
        self.pending: list[tuple[datetime, dict]] = []   # late events waiting to be released

    def _event(self, card: dict, merchant: dict, ts: datetime, amount_usd: float, channel: str, label: str) -> dict:
        cur = CURRENCY[merchant["country"]]
        amount = round(amount_usd / FX_TO_USD[cur], 2)
        declined = self.rnd.random() < (0.25 if label != "legit" else 0.04)
        return {
            "event_id": str(uuid.UUID(int=self.rnd.getrandbits(128))),
            "event_time": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "card_id": card["card_id"], "customer_id": card["customer_id"],
            "merchant_id": merchant["merchant_id"], "amount": amount, "currency": cur,
            "country": merchant["country"], "card_country": card["home_country"], "channel": channel,
            "status": "declined" if declined else "approved",
            "device_id": f"dev_{self.rnd.randrange(10**6):06d}",
            "sim_label": label,   # simulator ground truth; never used by the detection logic
        }

    def _legit(self, ts: datetime) -> list[dict]:
        card = self.rnd.choice(self.cards)
        abroad = self.rnd.random() < 0.07          # foreign merchants are mostly online shops
        country = self.rnd.choice(list(COUNTRIES)) if abroad else card["home_country"]
        m = self.rnd.choice(self.by_country.get(country) or self.merchants)
        typical = CATEGORIES[m["category"]][1]
        amt = max(1.0, self.rnd.lognormvariate(0, 0.6) * typical)
        ch = "ecom" if abroad and country != card["home_country"] else self.rnd.choices(["pos", "ecom", "contactless"], [0.45, 0.30, 0.25])[0]
        return [self._event(card, m, ts, amt, ch, "legit")]

    def _card_testing(self, ts: datetime) -> list[dict]:
        card = self.rnd.choice(self.cards)
        ms = [m for m in self.merchants if m["category"] == "Digital goods"] or self.merchants
        return [self._event(card, self.rnd.choice(ms), ts + timedelta(seconds=i * self.rnd.randint(4, 15)),
                            self.rnd.uniform(0.5, 3.0), "ecom", "card_testing") for i in range(self.rnd.randint(6, 10))]

    def _impossible_travel(self, ts: datetime) -> list[dict]:
        card = self.rnd.choice(self.cards)
        far = [c for c in COUNTRIES if c != card["home_country"]]
        m1 = self.rnd.choice(self.by_country.get(card["home_country"]) or self.merchants)
        m2 = self.rnd.choice(self.by_country[self.rnd.choice(far)])
        return [self._event(card, m1, ts, self.rnd.uniform(20, 120), "pos", "legit"),
                self._event(card, m2, ts + timedelta(minutes=self.rnd.randint(2, 12)), self.rnd.uniform(150, 900), "pos",
                            "impossible_travel")]

    def _high_risk_spend(self, ts: datetime) -> list[dict]:
        card = self.rnd.choice(self.cards)
        m = self.rnd.choice([m for m in self.merchants if m["risk_tier"] == "high"])
        return [self._event(card, m, ts, CATEGORIES[m["category"]][1] * self.rnd.uniform(8, 15), "ecom", "high_risk_spend")]

    def next_batch(self) -> list[str]:
        """Advance the clock and return serialised messages (may include late, duplicate and broken ones)."""
        if self.live:
            self.clock = datetime.now(timezone.utc)
        else:
            self.clock += timedelta(milliseconds=self.rnd.randint(50, 400))
        r = self.rnd.random()
        events = (self._card_testing(self.clock) if r < 0.004 else self._impossible_travel(self.clock) if r < 0.007
                  else self._high_risk_spend(self.clock) if r < 0.010 else self._legit(self.clock))
        out = []
        if self.rnd.random() < 0.004:  # valid JSON but bad data: caught by silver data-quality checks
            bad = dict(events[0])
            bad.update(self.rnd.choice([{"amount": -abs(bad["amount"])}, {"merchant_id": "M9999"}, {"channel": "fax"}]))
            bad["event_id"] = str(uuid.UUID(int=self.rnd.getrandbits(128)))
            events = events + [bad]
        for e in events:
            if self.rnd.random() < 0.03:  # late: hold back, release later
                self.pending.append((self.clock + timedelta(minutes=self.rnd.randint(1, 20)), e))
                continue
            out.append(json.dumps(e))
            if self.rnd.random() < 0.02:  # duplicate delivery
                out.append(json.dumps(e))
        due = [e for t, e in self.pending if t <= self.clock]
        self.pending = [(t, e) for t, e in self.pending if t > self.clock]
        out += [json.dumps(e) for e in due]
        if self.rnd.random() < 0.005:
            out.append(self.rnd.choice(['{"event_id": "broken"', json.dumps({"event_id": str(uuid.uuid4()), "amount": "abc"})]))
        return out

    def merchant_update(self) -> dict:
        """A change-data-capture record: risk tier or name change for an existing merchant."""
        m = dict(self.rnd.choice(self.merchants))
        m["risk_tier"] = self.rnd.choice(["low", "medium", "high"])
        m["updated_at"] = self.clock.isoformat(timespec="seconds").replace("+00:00", "Z")
        m["op"] = "update"
        return m


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=20000, help="0 = run forever")
    ap.add_argument("--rate", type=float, default=0, help="events per second, 0 = as fast as possible")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--to-file", help="write JSON lines to a file instead of Kafka")
    ap.add_argument("--merchant-updates", type=int, default=40)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    write_reference()
    sim = Simulator(seed=a.seed)
    if a.events == 0 or a.rate:
        sim.live = True
    sent = 0
    if a.to_file:
        with open(a.to_file, "w") as f:
            while a.events == 0 or sent < a.events:
                for msg in sim.next_batch():
                    f.write(msg + "\n")
                    sent += 1
        print(f"wrote {sent} messages to {a.to_file}")
        return

    from confluent_kafka import Producer

    p = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 20, "enable.idempotence": True, "compression.type": "zstd"})
    t0 = time.time()
    updates_every = max(a.events // max(a.merchant_updates, 1), 200) if a.events else 500
    while a.events == 0 or sent < a.events:
        for msg in sim.next_batch():
            key = json.loads(msg).get("card_id", "") if msg.startswith("{") and msg.endswith("}") else ""
            p.produce("payments", value=msg.encode(), key=(key or "").encode())
            sent += 1
        if sent % updates_every == 0:
            u = sim.merchant_update()
            p.produce("merchant_updates", value=json.dumps(u).encode(), key=u["merchant_id"].encode())
        p.poll(0)
        if a.rate:
            time.sleep(max(0.0, sent / a.rate - (time.time() - t0)))
    p.flush(30)
    print(f"produced {sent} payment messages in {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
