"""Realistic Indian UPI transaction generator with injected fraud scenarios.

Publishes JSON events to Kafka. Use --dry-run to print events without Kafka.

Fraud scenarios (ground truth is attached as is_fraud_label / fraud_type, the
Spark job never reads those columns; they are only for evaluating the rules):
  - velocity_burst : 8-12 small txns from one user in a few seconds
  - geo_hop        : same user transacting from 3-4 different cities within seconds
  - pin_bruteforce : 5-7 FAILED attempts followed by a successful txn
  - limit_skimming : one txn just under the Rs 1 lakh UPI limit (95k-99.9k)
"""
import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker

CITIES = [
    ("Mumbai", "Maharashtra"), ("Delhi", "Delhi"), ("Bengaluru", "Karnataka"),
    ("Hyderabad", "Telangana"), ("Chennai", "Tamil Nadu"), ("Kolkata", "West Bengal"),
    ("Pune", "Maharashtra"), ("Jaipur", "Rajasthan"), ("Indore", "Madhya Pradesh"),
    ("Ujjain", "Madhya Pradesh"), ("Ahmedabad", "Gujarat"), ("Lucknow", "Uttar Pradesh"),
]
# category -> (min, max) typical amount in INR
CATEGORIES = {
    "Grocery": (50, 1500), "Food Delivery": (100, 900), "Fuel": (300, 3000),
    "Mobile Recharge": (99, 999), "Electronics": (2000, 60000), "Travel": (500, 15000),
    "P2P Transfer": (100, 5000), "Utilities": (200, 5000),
}
MERCHANTS = {
    "Grocery": ["BigBasket", "DMart", "Reliance Fresh", "Local Kirana"],
    "Food Delivery": ["Zomato", "Swiggy", "Dominos", "Chai Point"],
    "Fuel": ["HPCL Pump", "IOCL Pump", "Bharat Petroleum"],
    "Mobile Recharge": ["Jio", "Airtel", "Vi"],
    "Electronics": ["Croma", "Vijay Sales", "Amazon", "Flipkart"],
    "Travel": ["IRCTC", "RedBus", "MakeMyTrip", "Ola", "Uber"],
    "P2P Transfer": ["Friend Transfer"],
    "Utilities": ["MSEB Electricity", "BSNL Broadband", "Indane Gas"],
}
HANDLES = ["okhdfcbank", "ybl", "paytm", "oksbi", "ibl", "axl"]
APPS = ["PhonePe", "GooglePay", "Paytm", "BHIM", "AmazonPay"]


def utc_now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def build_users(n, rng, fake):
    users = []
    for i in range(n):
        name = fake.first_name().lower()
        city, state = rng.choice(CITIES)
        users.append({
            "user_id": f"U{i + 1:05d}",
            "upi": f"{name}{rng.randint(10, 99)}@{rng.choice(HANDLES)}",
            "city": city, "state": state,
            "device_id": f"DEV-{uuid.UUID(int=rng.getrandbits(128)).hex[:10]}",
            "app": rng.choice(APPS),
        })
    return users


def make_event(user, rng, *, amount=None, category=None, city=None, status="SUCCESS",
               fraud_type=None, fake=None):
    category = category or rng.choice(list(CATEGORIES))
    lo, hi = CATEGORIES[category]
    if amount is None:
        amount = round(min(hi, max(lo, rng.lognormvariate(0, 0.6) * (lo + hi) / 4)), 2)
    c, s = (city, dict(CITIES)[city]) if city else (user["city"], user["state"])
    if not city and rng.random() < 0.05:           # normal users travel occasionally
        c, s = rng.choice(CITIES)
    merchant = rng.choice(MERCHANTS[category])
    return {
        "txn_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "event_time": utc_now_iso(),
        "user_id": user["user_id"],
        "payer_upi": user["upi"],
        "payee_upi": f"{merchant.lower().replace(' ', '')}@{rng.choice(HANDLES)}",
        "merchant_name": merchant,
        "category": category,
        "amount": float(amount),
        "city": c, "state": s,
        "device_id": user["device_id"],
        "app": user["app"],
        "status": status,
        "is_fraud_label": fraud_type is not None,
        "fraud_type": fraud_type,
    }


def scenario_velocity_burst(user, rng):
    return [(make_event(user, rng, amount=rng.randint(200, 2000), category="P2P Transfer",
                        fraud_type="velocity_burst"), 0.15) for _ in range(rng.randint(8, 12))]


def scenario_geo_hop(user, rng):
    cities = rng.sample([c for c, _ in CITIES], rng.randint(3, 4))
    return [(make_event(user, rng, amount=rng.randint(2000, 9000), city=c,
                        fraud_type="geo_hop"), 0.5) for c in cities]


def scenario_pin_bruteforce(user, rng):
    events = [(make_event(user, rng, amount=rng.randint(1000, 8000), category="P2P Transfer",
                          status="FAILED", fraud_type="pin_bruteforce"), 0.3)
              for _ in range(rng.randint(5, 7))]
    events.append((make_event(user, rng, amount=rng.randint(5000, 25000), category="P2P Transfer",
                              fraud_type="pin_bruteforce"), 0.3))
    return events


def scenario_limit_skimming(user, rng):
    return [(make_event(user, rng, amount=round(rng.uniform(95000, 99900), 2),
                        category="P2P Transfer", fraud_type="limit_skimming"), 0.2)]


SCENARIOS = [scenario_velocity_burst, scenario_geo_hop, scenario_pin_bruteforce,
             scenario_limit_skimming]


def event_stream(rate=5.0, fraud_rate=0.04, n_users=500, seed=None):
    """Yield (event, sleep_after_seconds) forever."""
    rng = random.Random(seed)
    fake = Faker("en_IN")
    if seed is not None:
        Faker.seed(seed)
    users = build_users(n_users, rng, fake)
    while True:
        user = rng.choice(users)
        if rng.random() < fraud_rate:
            for ev, delay in rng.choice(SCENARIOS)(user, rng):
                yield ev, delay
        else:
            yield make_event(user, rng), 1.0 / rate


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=5.0, help="normal txns per second")
    ap.add_argument("--fraud-rate", type=float, default=0.04, help="share of ticks that start a fraud scenario")
    ap.add_argument("--users", type=int, default=500)
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--max-events", type=int, default=0, help="stop after N events (0 = forever)")
    ap.add_argument("--dry-run", action="store_true", help="print JSON instead of sending to Kafka")
    args = ap.parse_args()

    producer = None
    topic = os.getenv("KAFKA_TOPIC", "upi_transactions")
    if not args.dry_run:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")})

    sent = 0
    try:
        for ev, delay in event_stream(args.rate, args.fraud_rate, args.users, args.seed):
            payload = json.dumps(ev)
            if producer:
                producer.produce(topic, key=ev["user_id"], value=payload)
                producer.poll(0)
            else:
                print(payload)
            sent += 1
            if sent % 100 == 0 and producer:
                print(f"sent {sent} events", flush=True)
            if args.max_events and sent >= args.max_events:
                break
            time.sleep(delay)
    except KeyboardInterrupt:
        pass
    finally:
        if producer:
            producer.flush(10)


if __name__ == "__main__":
    main()
