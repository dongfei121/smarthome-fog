"""Unit tests for the fog node processing stages (no MQTT/AWS needed)."""

import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "fog"))

from fog_node import FogNode  # noqa: E402


@pytest.fixture
def node(tmp_path):
    cfg = {
        "broker": {"host": "localhost", "port": 1883},
        "fog": {
            "aggregation_window": 30, "batch_size": 5, "batch_timeout": 10,
            "zscore_threshold": 3.0, "dispatcher": "local",
            "buffer_db": str(tmp_path / "buf.sqlite"),
        },
        "aws": {},
    }
    return FogNode(cfg)


def test_filter_drops_physically_impossible(node):
    assert node.is_valid({"type": "temperature", "value": 21.5})
    assert not node.is_valid({"type": "temperature", "value": 250})
    assert not node.is_valid({"type": "humidity", "value": 200})
    assert node.is_valid({"type": "co2", "value": 420})


def test_zscore_flags_spike_then_adapts(node):
    r = lambda v: {"device_id": "d1", "value": v}  # noqa: E731
    for i in range(12):                      # build baseline ~20
        assert not node.is_anomaly(r(20 + (i % 5) * 0.1))
    assert node.is_anomaly(r(80.0))          # spike flagged
    # baseline must absorb the spike: next normal reading is NOT flagged
    assert not node.is_anomaly(r(20.0))


def test_batch_dispatch_at_size(node):
    rec = {"device_id": "d1", "room": "kitchen", "type": "motion",
           "value": 1, "unit": "event", "ts": 1.0, "anomaly": False}
    for _ in range(4):
        node.add_to_batch(dict(rec))
    assert len(node.batch) == 4
    node.add_to_batch(dict(rec))             # 5th record hits batch_size
    assert node.batch == []
    assert node.batch_id == 1


def test_aggregation_produces_window_summary(node):
    base = {"device_id": "d2", "room": "bedroom", "type": "temperature",
            "unit": "C", "anomaly": False}
    node.agg_buckets["d2"] = [dict(base, value=v, ts=float(i))
                              for i, v in enumerate([20.0, 21.0, 22.0])]
    node.flush_aggregates()
    assert len(node.batch) == 1
    agg = node.batch[0]["agg"]
    assert agg["n"] == 3 and agg["min"] == 20.0 and agg["max"] == 22.0
    assert agg["avg"] == pytest.approx(21.0)
