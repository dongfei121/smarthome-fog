"""
Lambda: ingest — the scalable entry point of the backend.

Pipeline:  IoT Core Rule -> SQS -> (this Lambda, auto-scaling) -> DynamoDB
                                          └─ anomalous records -> SNS alert

SQS decouples ingestion from storage (buffering/peak-shaving); Lambda scales
concurrency with queue depth automatically — this is the project's core
scalability mechanism (cf. Lab 4: direct writes collapse at 500 msg/s).

Environment variables:
  TABLE_NAME     DynamoDB table (default SensorData)
  SNS_TOPIC_ARN  topic for anomaly alerts (optional; skip publish if empty)

Trigger: SQS event source mapping, batch size 10.
Partial-failure handling: returns batchItemFailures so only failed SQS
messages are retried, not the whole batch (ReportBatchItemFailures).
"""

import json
import os
import time
from decimal import Decimal

import boto3

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(os.environ.get("TABLE_NAME", "SensorData"))
sns = boto3.client("sns")
TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")

TTL_DAYS = 7  # readings auto-expire to keep the table lean


def to_item(rec: dict, node_id: str, batch_id: int) -> dict:
    """Map one fog record to a DynamoDB item. PK=device_id, SK=ts."""
    item = {
        "device_id": rec["device_id"],
        "ts": Decimal(str(rec["ts"])),
        "room": rec["room"],
        "type": rec["type"],
        "value": Decimal(str(rec["value"])),
        "unit": rec.get("unit", ""),
        "anomaly": bool(rec.get("anomaly", False)),
        "node_id": node_id,
        "batch_id": batch_id,
        "expire_at": int(float(rec["ts"])) + TTL_DAYS * 86400,  # DynamoDB TTL
    }
    if "agg" in rec:  # window aggregate produced by the fog node
        item["agg"] = {k: Decimal(str(v)) for k, v in rec["agg"].items()}
    return item


ALERT_COOLDOWN = 600          # one alert email per 10 min across all devices
_last_alert: dict = {}        # survives between invocations of a warm Lambda
# NOTE: state is per Lambda container; concurrent/cold instances each have
# their own timer. Production would keep this in DynamoDB/ElastiCache.


def alert(rec: dict):
    if not TOPIC_ARN:
        return
    now = time.time()
    if now - _last_alert.get("global", 0) < ALERT_COOLDOWN:
        return
    _last_alert["global"] = now
    sns.publish(
        TopicArn=TOPIC_ARN,
        Subject=f"[SmartHome] anomaly: {rec['type']} in {rec['room']}",
        Message=(f"Device {rec['device_id']} reported {rec['type']} = "
                 f"{rec['value']} {rec.get('unit', '')} at ts={rec['ts']} "
                 f"(flagged by fog node z-score detector)"),
    )


def lambda_handler(event, context):
    failures = []
    for msg in event["Records"]:
        try:
            batch = json.loads(msg["body"], parse_float=Decimal)
            records = batch.get("records", [])
            with table.batch_writer() as writer:   # auto-batches 25-item puts
                for rec in records:
                    writer.put_item(to_item(rec, batch.get("node_id", "?"),
                                            batch.get("batch_id", 0)))
            for rec in records:
                if rec.get("anomaly"):
                    alert(rec)
        except Exception as e:                     # noqa: BLE001
            print(f"ERROR processing message {msg['messageId']}: {e}")
            failures.append({"itemIdentifier": msg["messageId"]})
    print(f"processed={len(event['Records']) - len(failures)} "
          f"failed={len(failures)}")
    return {"batchItemFailures": failures}
