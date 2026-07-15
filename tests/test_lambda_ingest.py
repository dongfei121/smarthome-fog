"""Unit tests for the ingest Lambda mapping + alert cooldown (no AWS calls)."""

import os
import pathlib
import sys
from decimal import Decimal

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "aws"))

import lambda_ingest as L  # noqa: E402


def test_to_item_maps_types_and_ttl():
    rec = {"device_id": "kitchen-temperature-01", "ts": 1751400000.123,
           "room": "kitchen", "type": "temperature", "value": 21.5,
           "unit": "C", "anomaly": False,
           "agg": {"avg": 21.5, "min": 20.1, "max": 22.9, "n": 6}}
    item = L.to_item(rec, "fog-node-1", 42)
    assert item["ts"] == Decimal("1751400000.123")
    assert item["value"] == Decimal("21.5")
    assert item["expire_at"] == 1751400000 + 7 * 86400
    assert item["agg"]["n"] == Decimal("6")
    assert item["anomaly"] is False


class FakeSNS:
    def __init__(self):
        self.count = 0

    def publish(self, **kwargs):
        self.count += 1


def test_alert_cooldown_limits_emails(monkeypatch):
    fake = FakeSNS()
    monkeypatch.setattr(L, "sns", fake)
    monkeypatch.setattr(L, "TOPIC_ARN", "arn:aws:sns:us-east-1:0:test")
    L._last_alert.clear()
    rec = {"device_id": "d1", "room": "kitchen", "type": "temperature",
           "value": 88.0, "unit": "C", "ts": 1.0}
    L.alert(rec)
    L.alert(rec)                              # inside cooldown window
    assert fake.count == 1


def test_alert_disabled_without_topic(monkeypatch):
    fake = FakeSNS()
    monkeypatch.setattr(L, "sns", fake)
    monkeypatch.setattr(L, "TOPIC_ARN", "")
    L._last_alert.clear()
    L.alert({"device_id": "d1", "room": "x", "type": "t", "value": 1, "ts": 1})
    assert fake.count == 0
