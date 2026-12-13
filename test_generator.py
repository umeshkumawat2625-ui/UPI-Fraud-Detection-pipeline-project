import itertools
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "producer"))
from transaction_generator import event_stream  # noqa: E402

REQUIRED = {"txn_id", "event_time", "user_id", "payer_upi", "payee_upi", "merchant_name",
            "category", "amount", "city", "state", "device_id", "app", "status",
            "is_fraud_label", "fraud_type"}


def sample(n=3000, fraud_rate=0.05, seed=7):
    return [e for e, _ in itertools.islice(event_stream(5, fraud_rate, 200, seed), n)]


def test_schema_and_json_serialisable():
    for e in sample(200):
        assert REQUIRED == set(e), set(e) ^ REQUIRED
        json.dumps(e)
        assert e["amount"] > 0 and e["status"] in ("SUCCESS", "FAILED")
        assert e["event_time"].endswith("Z")


def test_unique_txn_ids():
    ids = [e["txn_id"] for e in sample()]
    assert len(ids) == len(set(ids))


def test_all_fraud_scenarios_appear():
    types = {e["fraud_type"] for e in sample() if e["is_fraud_label"]}
    assert types == {"velocity_burst", "geo_hop", "pin_bruteforce", "limit_skimming"}


def test_limit_skimming_is_below_upi_limit():
    for e in sample():
        if e["fraud_type"] == "limit_skimming":
            assert 95000 <= e["amount"] < 100000


def test_geo_hop_uses_multiple_cities():
    events = sample()
    by_user = {}
    for e in events:
        if e["fraud_type"] == "geo_hop":
            by_user.setdefault(e["user_id"], set()).add(e["city"])
    assert any(len(c) >= 3 for c in by_user.values())


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("PASS", name)
