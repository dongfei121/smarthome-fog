"""
Load test for the SmartHome-Fog pipeline. Two modes:

  ingest  stress the WRITE path: publish fog-style batches to AWS IoT Core
          at a configurable rate, emulating hundreds of sensors (cf. Lab 4).
          Evidence: SQS depth, Lambda concurrency, DynamoDB write metrics.

      python loadtest.py ingest --rate 20 --records 25 --duration 120 \
             --config ../config.yaml
      (20 batches/s x 25 records = 500 records/s, the Lab-4 scenario)

  api     stress the READ path: concurrent GETs against the query API,
          reporting avg / p50 / p95 latency and error count.

      python loadtest.py api --base https://xxxx.execute-api.us-east-1.amazonaws.com \
             --path /latest --concurrency 20 --requests 400

Run from the EC2 instance (certs + config already there).
Records are marked anomaly=false so the SNS alert path stays quiet.
"""

import argparse
import json
import os
import random
import statistics
import threading
import time
import urllib.request

import yaml


# ---------------------------------------------------------------- ingest ----
def run_ingest(args):
    import paho.mqtt.client as mqtt

    with open(args.config) as f:
        cfg = yaml.safe_load(f)
    a = cfg["aws"]
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="loadtest")
    client.tls_set(ca_certs=a["ca"], certfile=a["cert"], keyfile=a["key"])
    client.connect(a["endpoint"], a["port"])
    client.loop_start()

    topic = "fog/loadtest/batch"          # matches IoT rule fog/+/batch
    sent = failed = 0
    interval = 1.0 / args.rate
    t_end = time.time() + args.duration
    t0 = time.time()
    batch_id = 0

    print(f"[ingest] {args.rate} batch/s x {args.records} records "
          f"= {args.rate * args.records} records/s for {args.duration}s")
    while time.time() < t_end:
        tick = time.time()
        batch_id += 1
        records = [{
            "device_id": f"loadtest-temperature-{i:03d}",
            "room": "loadtest", "type": "temperature",
            "value": round(21 + random.gauss(0, 0.5), 2), "unit": "C",
            "ts": round(time.time(), 3), "anomaly": False,
        } for i in range(args.records)]
        payload = json.dumps({"node_id": "loadtest", "batch_id": batch_id,
                              "sent_ts": round(time.time(), 3),
                              "records": records})
        info = client.publish(topic, payload, qos=1)
        try:
            info.wait_for_publish(timeout=10)
            sent += 1
        except (ValueError, RuntimeError):
            failed += 1
        if batch_id % (args.rate * 10 or 10) == 0:
            el = time.time() - t0
            print(f"[ingest] t={el:5.0f}s sent={sent} failed={failed} "
                  f"({sent * args.records / el:.0f} records/s effective)")
        time.sleep(max(0.0, interval - (time.time() - tick)))

    el = time.time() - t0
    print(f"[ingest] DONE sent={sent} batches ({sent * args.records} records) "
          f"failed={failed} in {el:.0f}s "
          f"-> {sent * args.records / el:.0f} records/s")
    print("Now screenshot: SQS Monitoring, Lambda concurrency/invocations, "
          "DynamoDB write usage.")


# ------------------------------------------------------------------- api ----
def run_api(args):
    url = args.base.rstrip("/") + args.path
    latencies, errors = [], [0]
    lock = threading.Lock()
    per_thread = args.requests // args.concurrency

    def worker():
        for _ in range(per_thread):
            t0 = time.time()
            try:
                with urllib.request.urlopen(url, timeout=30) as r:
                    r.read()
                dt = (time.time() - t0) * 1000
                with lock:
                    latencies.append(dt)
            except Exception:               # noqa: BLE001
                with lock:
                    errors[0] += 1

    print(f"[api] {args.requests} GET {url} with {args.concurrency} threads")
    t0 = time.time()
    threads = [threading.Thread(target=worker) for _ in range(args.concurrency)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    el = time.time() - t0

    if latencies:
        ls = sorted(latencies)
        print(f"[api] DONE {len(ls)} ok, {errors[0]} errors in {el:.1f}s "
              f"({len(ls) / el:.1f} req/s)")
        print(f"[api] latency ms: avg={statistics.fmean(ls):.0f} "
              f"p50={ls[len(ls) // 2]:.0f} p95={ls[int(len(ls) * .95)]:.0f} "
              f"max={ls[-1]:.0f}")
    else:
        print(f"[api] all {errors[0]} requests failed — check URL")


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="mode", required=True)

    p1 = sub.add_parser("ingest")
    p1.add_argument("--rate", type=int, default=20, help="batches per second")
    p1.add_argument("--records", type=int, default=25, help="records per batch")
    p1.add_argument("--duration", type=int, default=120, help="seconds")
    p1.add_argument("--config",
                    default=os.path.join(os.path.dirname(__file__), "..",
                                         "config.yaml"))

    p2 = sub.add_parser("api")
    p2.add_argument("--base", required=True, help="API invoke URL")
    p2.add_argument("--path", default="/latest")
    p2.add_argument("--concurrency", type=int, default=20)
    p2.add_argument("--requests", type=int, default=400)

    args = ap.parse_args()
    run_ingest(args) if args.mode == "ingest" else run_api(args)


if __name__ == "__main__":
    main()
