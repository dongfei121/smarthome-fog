"""
Fog node: subscribes to raw sensor data on the local MQTT broker and applies
edge processing BEFORE anything reaches the cloud:

  1. FILTER      drop physically impossible readings (sensor faults)
  2. ANOMALY     sliding-window z-score per device; flag outliers
  3. AGGREGATE   avg/min/max over a time window for continuous sensors
                 (motion events pass through immediately)
  4. BATCH       accumulate N records or T seconds, then dispatch ONE payload
  5. TRANSLATE   local plaintext MQTT -> TLS MQTT to AWS IoT Core (aws mode)

This reduces upstream message volume by ~80% versus raw pass-through and is
the core fog-computing argument of the project report.

Usage:  python fog_node.py [--config ../config.yaml]
"""

import argparse
import json
import os
import statistics
import threading
import time
from collections import defaultdict, deque

import paho.mqtt.client as mqtt
import yaml

from dispatcher import make_dispatcher

# Physically plausible ranges — anything outside is a faulty reading, dropped.
VALID_RANGE = {
    "temperature": (-20, 100), "humidity": (0, 150),
    "co2": (300, 10000), "power": (0, 10000), "motion": (0, 1),
}
CONTINUOUS = {"temperature", "humidity", "co2", "power"}  # aggregated types


class FogNode:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        f = cfg["fog"]
        self.window = f["aggregation_window"]
        self.batch_size = f["batch_size"]
        self.batch_timeout = f["batch_timeout"]
        self.z_thresh = f["zscore_threshold"]

        self.history = defaultdict(lambda: deque(maxlen=30))  # per-device values
        self.agg_buckets = defaultdict(list)                  # per-device window
        self.batch, self.batch_id = [], 0
        self.last_dispatch = time.time()
        self.lock = threading.Lock()
        self.stats = {"received": 0, "dropped": 0, "anomalies": 0, "dispatched": 0}
        self.dispatcher = make_dispatcher(cfg)

    # ---- stage 1: filter ---------------------------------------------------
    def is_valid(self, r: dict) -> bool:
        lo, hi = VALID_RANGE.get(r["type"], (float("-inf"), float("inf")))
        return lo <= r["value"] <= hi

    # ---- stage 2: anomaly detection -----------------------------------------
    def is_anomaly(self, r: dict) -> bool:
        hist = self.history[r["device_id"]]
        flagged = False
        if len(hist) >= 10:
            mean = statistics.fmean(hist)
            stdev = statistics.pstdev(hist) or 1e-6
            flagged = abs(r["value"] - mean) / stdev > self.z_thresh
        # ALWAYS append, even when flagged: a legitimate level shift (e.g. an
        # appliance switching on) must become the new baseline, otherwise every
        # subsequent reading is flagged forever. A one-off spike only inflates
        # the window briefly (deque maxlen evicts it).
        hist.append(r["value"])
        return flagged

    # ---- stage 3: aggregation ------------------------------------------------
    def flush_aggregates(self):
        """Close the current window: one summary record per device."""
        for device_id, readings in self.agg_buckets.items():
            vals = [x["value"] for x in readings]
            r0 = readings[0]
            self.add_to_batch({
                "device_id": device_id, "room": r0["room"], "type": r0["type"],
                "unit": r0["unit"], "ts": round(time.time(), 3),
                "agg": {"avg": round(statistics.fmean(vals), 2),
                        "min": min(vals), "max": max(vals), "n": len(vals)},
                "value": round(statistics.fmean(vals), 2),
                "anomaly": any(x.get("anomaly") for x in readings),
            })
        self.agg_buckets.clear()

    # ---- stage 4: batching -----------------------------------------------------
    def add_to_batch(self, record: dict):
        self.batch.append(record)
        if len(self.batch) >= self.batch_size:
            self.dispatch()

    def dispatch(self):
        if not self.batch:
            self.last_dispatch = time.time()
            return
        self.batch_id += 1
        payload = {"node_id": "fog-node-1", "batch_id": self.batch_id,
                   "sent_ts": round(time.time(), 3), "records": self.batch}
        self.dispatcher.dispatch(payload)
        self.stats["dispatched"] += len(self.batch)
        self.batch = []
        self.last_dispatch = time.time()

    # ---- MQTT plumbing -----------------------------------------------------------
    def on_message(self, _client, _userdata, msg):
        try:
            r = json.loads(msg.payload)
        except json.JSONDecodeError:
            return
        with self.lock:
            self.stats["received"] += 1
            if not self.is_valid(r):                      # stage 1
                self.stats["dropped"] += 1
                return
            r["anomaly"] = self.is_anomaly(r)             # stage 2
            if r["anomaly"]:
                self.stats["anomalies"] += 1
                self.add_to_batch(r)                      # anomalies sent raw, fast
            elif r["type"] in CONTINUOUS:
                self.agg_buckets[r["device_id"]].append(r)  # stage 3
            else:
                self.add_to_batch(r)                      # motion: pass-through

    def timers(self):
        """Background loop: close aggregation windows / flush stale batches."""
        last_window = time.time()
        while True:
            time.sleep(1)
            with self.lock:
                now = time.time()
                if now - last_window >= self.window:
                    self.flush_aggregates()
                    last_window = now
                if now - self.last_dispatch >= self.batch_timeout:
                    self.dispatch()
                if int(now) % 30 == 0:
                    print(f"[fog] stats {self.stats}")

    def run(self):
        b = self.cfg["broker"]
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="fog-node")
        client.on_message = self.on_message
        client.connect(b["host"], b["port"])
        client.subscribe("home/#", qos=0)
        threading.Thread(target=self.timers, daemon=True).start()
        print(f"[fog] running — window={self.window}s batch={self.batch_size}"
              f"/{self.batch_timeout}s dispatcher={self.cfg['fog']['dispatcher']}")
        client.loop_forever()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config",
                    default=os.path.join(os.path.dirname(__file__),
                                         "..", "config.yaml"))
    args = ap.parse_args()
    with open(args.config) as fh:
        cfg = yaml.safe_load(fh)
    cfg["broker"]["host"] = os.getenv("SHF_BROKER_HOST", cfg["broker"]["host"])
    FogNode(cfg).run()


if __name__ == "__main__":
    main()
