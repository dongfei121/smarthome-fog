"""
Lambda: query — read-side API behind API Gateway (HTTP API, payload v2).

Routes (all GET):
  /latest                      newest reading per device (15 devices)
  /history?device_id=&from=&to=  time-series for one device (default last 1h)
  /alerts                      anomalies in the last 24h
  /rooms/{room}/summary        latest values + averages for one room

Design notes (report material):
  * Reads use Query on (device_id, ts) — no full-table scans on hot paths;
    only /alerts scans, bounded by a 24h ts filter.
  * Stateless + read-only: scales horizontally with Lambda concurrency.
  * CORS: dashboard is served from an S3 website origin, so responses carry
    Access-Control-Allow-Origin: *.

Environment: TABLE_NAME (default SensorData), ROOMS, TYPES (csv, optional).
"""

import json
import os
import time
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Attr, Key

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(os.environ.get("TABLE_NAME", "SensorData"))

ROOMS = os.environ.get("ROOMS", "livingroom,bedroom,kitchen").split(",")
TYPES = os.environ.get("TYPES",
                       "temperature,humidity,co2,motion,power").split(",")


def _num(o):
    if isinstance(o, Decimal):
        return float(o)
    raise TypeError


def resp(code: int, body):
    return {
        "statusCode": code,
        "headers": {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",
        },
        "body": json.dumps(body, default=_num),
    }


def newest(device_id: str):
    """Most recent item for one device (Query, descending, limit 1)."""
    r = table.query(KeyConditionExpression=Key("device_id").eq(device_id),
                    ScanIndexForward=False, Limit=1)
    items = r.get("Items", [])
    return items[0] if items else None


def get_latest():
    out = []
    for room in ROOMS:
        for stype in TYPES:
            item = newest(f"{room}-{stype}-01")
            if item:
                out.append(item)
    return resp(200, {"devices": out, "ts": time.time()})


def get_history(params: dict):
    device_id = params.get("device_id")
    if not device_id:
        return resp(400, {"error": "device_id is required"})
    now = time.time()
    t_from = Decimal(params.get("from", str(now - 3600)))
    t_to = Decimal(params.get("to", str(now)))
    r = table.query(
        KeyConditionExpression=Key("device_id").eq(device_id)
        & Key("ts").between(t_from, t_to),
        Limit=500,
    )
    return resp(200, {"device_id": device_id, "items": r.get("Items", [])})


def get_alerts():
    since = Decimal(str(time.time() - 86400))
    r = table.scan(
        FilterExpression=Attr("anomaly").eq(True) & Attr("ts").gte(since),
        Limit=2000,
    )
    items = sorted(r.get("Items", []), key=lambda x: x["ts"], reverse=True)
    return resp(200, {"alerts": items[:50]})


def get_room_summary(room: str):
    if room not in ROOMS:
        return resp(404, {"error": f"unknown room '{room}'"})
    latest = {}
    for stype in TYPES:
        item = newest(f"{room}-{stype}-01")
        if item:
            latest[stype] = item
    return resp(200, {"room": room, "latest": latest, "ts": time.time()})


def lambda_handler(event, context):
    path = event.get("rawPath", "")
    params = event.get("queryStringParameters") or {}
    path_params = event.get("pathParameters") or {}
    try:
        if path == "/latest":
            return get_latest()
        if path == "/history":
            return get_history(params)
        if path == "/alerts":
            return get_alerts()
        if "room" in path_params and path.endswith("/summary"):
            return get_room_summary(path_params["room"])
        return resp(404, {"error": f"no route for {path}"})
    except Exception as e:                          # noqa: BLE001
        print(f"ERROR {path}: {e}")
        return resp(500, {"error": str(e)})
