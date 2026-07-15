"""
Sensor layer: simulates 5 smart-home sensor types across multiple rooms.

Each (room, sensor_type) pair runs in its own thread and publishes JSON
readings to a local MQTT broker on topic  home/<room>/<sensor_type>.

Realism techniques:
  temperature : daily sine cycle + Gaussian noise
  humidity    : negatively correlated with temperature + noise
  co2         : 400 ppm baseline, rises while room is "occupied" (random walk)
  motion      : Poisson-process PIR events (0/1)
  power       : base load + random appliance on/off step changes

Anomaly injection (--anomaly-rate) randomly replaces readings with
out-of-range values so the fog node's detection & SNS alerts can be demoed.

Usage:
    python simulator.py [--config ../config.yaml] [--anomaly-rate 0.02]
Env overrides: SHF_BROKER_HOST, SHF_BROKER_PORT, SHF_ANOMALY_RATE
"""

import argparse
import json
import math
import os
import random
import threading
import time

import paho.mqtt.client as mqtt
import yaml


def load_config(path: str) -> dict:
    with open(path) as f:
        cfg = yaml.safe_load(f)
    # Environment-variable overrides (CA requirement: configurable frequency)
    cfg["broker"]["host"] = os.getenv("SHF_BROKER_HOST", cfg["broker"]["host"])
    cfg["broker"]["port"] = int(os.getenv("SHF_BROKER_PORT", cfg["broker"]["port"]))
    if "SHF_ANOMALY_RATE" in os.environ:
        cfg["anomaly_rate"] = float(os.environ["SHF_ANOMALY_RATE"])
    return cfg


class SensorDevice(threading.Thread):
    """One virtual device = one thread publishing readings forever."""

    def __init__(self, room: str, stype: str, cfg: dict, client: mqtt.Client):
        super().__init__(daemon=True)
        self.room, self.stype, self.cfg, self.client = room, stype, cfg, client
        self.device_id = f"{room}-{stype}-01"
        self.anomaly_rate = cfg["anomaly_rate"]
        # per-device random state so rooms don't move in lockstep
        self.rng = random.Random(hash(self.device_id) & 0xFFFF)
        self.co2 = 400.0 + self.rng.uniform(0, 50)   # co2 random-walk state
        self.appliance_w = 0.0                        # power step state

    # ---- generators ------------------------------------------------------
    def gen_temperature(self, t):
        base = 21 + 4 * math.sin(2 * math.pi * (t % 86400) / 86400)  # daily cycle
        return round(base + self.rng.gauss(0, 0.3), 2), "C"

    def gen_humidity(self, t):
        temp, _ = self.gen_temperature(t)
        return round(70 - 1.5 * (temp - 18) + self.rng.gauss(0, 2), 1), "%"

    def gen_co2(self, t):
        occupied = (t % 3600) < 2000  # crude occupancy pattern
        drift = self.rng.uniform(2, 15) if occupied else -self.rng.uniform(2, 10)
        self.co2 = max(400.0, min(2000.0, self.co2 + drift))
        return int(self.co2), "ppm"

    def gen_power(self, t):
        if self.rng.random() < 0.05:  # appliance toggles
            self.appliance_w = self.rng.choice([0, 60, 150, 800, 2000])
        return round(90 + self.appliance_w + self.rng.gauss(0, 5), 1), "W"

    ANOMALIES = {  # values far outside physical norms, for alert demos
        "temperature": lambda r: r.uniform(55, 90),
        "humidity": lambda r: r.uniform(98, 120),
        "co2": lambda r: r.uniform(4000, 8000),
        "power": lambda r: r.uniform(5000, 9000),
    }

    def make_reading(self):
        t = time.time()
        value, unit = getattr(self, f"gen_{self.stype}")(t)
        anomaly = self.rng.random() < self.anomaly_rate and self.stype in self.ANOMALIES
        if anomaly:
            value = round(self.ANOMALIES[self.stype](self.rng), 1)
        return {
            "device_id": self.device_id,
            "room": self.room,
            "type": self.stype,
            "value": value,
            "unit": unit,
            "ts": round(t, 3),
        }

    def publish(self, payload: dict):
        topic = f"home/{self.room}/{self.stype}"
        self.client.publish(topic, json.dumps(payload), qos=0)

    def run(self):
        if self.stype == "motion":
            self.run_motion()
            return
        interval = self.cfg["sensors"][self.stype]["interval"]
        while True:
            self.publish(self.make_reading())
            time.sleep(interval)

    def run_motion(self):
        """PIR events via a Poisson process: exponential inter-arrival times."""
        rate = self.cfg["sensors"]["motion"]["rate_per_min"] / 60.0
        while True:
            time.sleep(self.rng.expovariate(rate))
            self.publish({
                "device_id": self.device_id, "room": self.room, "type": "motion",
                "value": 1, "unit": "event", "ts": round(time.time(), 3),
            })


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config",
                    default=os.path.join(os.path.dirname(__file__),
                                         "..", "config.yaml"))
    ap.add_argument("--anomaly-rate", type=float, default=None)
    args = ap.parse_args()

    cfg = load_config(args.config)
    if args.anomaly_rate is not None:
        cfg["anomaly_rate"] = args.anomaly_rate

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="sensor-sim")
    client.connect(cfg["broker"]["host"], cfg["broker"]["port"])
    client.loop_start()

    devices = [SensorDevice(room, stype, cfg, client)
               for room in cfg["rooms"] for stype in cfg["sensors"]]
    for d in devices:
        d.start()
    print(f"[simulator] {len(devices)} devices running "
          f"(anomaly_rate={cfg['anomaly_rate']}) — Ctrl+C to stop")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
