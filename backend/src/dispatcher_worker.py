"""SQS işçisi: HMAC-SHA256 imzalı webhook/bildirim teslimatı (simülasyon)."""
import hashlib
import hmac
import json
import os
import time
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key

import router_rules

_table = None


def table():
    global _table
    if _table is None:
        _table = boto3.resource("dynamodb").Table(os.environ["TABLE_NAME"])
    return _table


class DeliveryError(Exception):
    pass


def sign(body: str, secret: str, timestamp: str) -> str:
    msg = f"{timestamp}.{body}".encode("utf-8")
    return hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()


def get_subscriptions(merchant_id, event_type):
    resp = table().query(
        KeyConditionExpression=Key("PK").eq(f"MERCHANT#{merchant_id}") & Key("SK").begins_with("SUB#")
    )
    return [s for s in resp.get("Items", []) if event_type in s.get("event_types", [])]


def _log(event_id, status, attempt, note, queue=None):
    now = int(time.time() * 1000)
    table().put_item(Item={
        "PK": f"EVENT#{event_id}", "SK": f"ATTEMPT#{now:015d}",
        "status": status, "attempt": attempt, "note": note,
    })
    names = {"#s": "delivery_status"}
    values = {":s": status}
    expr = "SET #s = :s"
    if queue:
        expr += ", queue = :q"
        values[":q"] = queue
    table().update_item(
        Key={"PK": f"EVENT#{event_id}", "SK": "META"},
        UpdateExpression=expr, ExpressionAttributeNames=names, ExpressionAttributeValues=values,
    )


def deliver(detail, attempt, secret):
    """Tek bir olayı tüm ilgili abonelere teslim eder (simülasyon)."""
    event_id = detail["event_id"]
    body = json.dumps(detail, default=lambda o: float(o) if isinstance(o, Decimal) else str(), sort_keys=True)
    ts = str(int(time.time()))
    signature = sign(body, secret, ts)

    if detail.get("simulate_failure"):
        raise DeliveryError(f"Simulated delivery failure for {event_id} (signature={signature[:8]})")

    subs = get_subscriptions(detail["merchant_id"], detail["event_type"])
    targets = [f"{s['channel']}:{s['target']}" for s in subs] or ["NO_SUBSCRIPTION"]
    _log(event_id, "DELIVERED", attempt,
         f"signature={signature} timestamp={ts} targets={','.join(targets)}")


def process_record(record, secret):
    envelope = json.loads(record["body"])
    detail = envelope.get("detail", envelope)
    attempt = int(record.get("attributes", {}).get("ApproximateReceiveCount", "1"))
    try:
        deliver(detail, attempt, secret)
    except DeliveryError as exc:
        status = "DLQ_FAILED" if router_rules.should_dead_letter(attempt) else "RETRYING"
        _log(detail["event_id"], status, attempt, str(exc))
        raise


def lambda_handler(event, context):
    secret = os.environ.get("SIGNING_SECRET", "")
    failures = []
    for record in event.get("Records", []):
        try:
            process_record(record, secret)
        except Exception:  # SQS retry -> DLQ
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}
