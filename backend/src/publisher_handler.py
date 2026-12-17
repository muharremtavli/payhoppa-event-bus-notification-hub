"""Olay kabul API'si (Lambda Function URL) ve EventBridge yayınlayıcı."""
import base64
import json
import os
import time
import uuid
from decimal import Decimal, InvalidOperation

import boto3
from boto3.dynamodb.conditions import Attr

import router_rules

CHANNELS = {"WEBHOOK", "EMAIL", "SLACK"}
_clients = {}


def client(name):
    if name not in _clients:
        _clients[name] = boto3.client(name)
    return _clients[name]


def table():
    if "table" not in _clients:
        _clients["table"] = boto3.resource("dynamodb").Table(os.environ["TABLE_NAME"])
    return _clients["table"]


def _default(o):
    if isinstance(o, Decimal):
        return int(o) if o == o.to_integral_value() else float(o)
    raise TypeError(type(o))


def response(status, body=None):
    # CORS başlıkları Function URL tarafından eklenir; burada eklenmez (çift başlık çakışması olmasın).
    resp = {"statusCode": status, "headers": {"Content-Type": "application/json; charset=utf-8"}}
    resp["body"] = "" if body is None else json.dumps(body, default=_default, ensure_ascii=False)
    return resp


def parse_body(event):
    raw = event.get("body") or ""
    if event.get("isBase64Encoded"):
        raw = base64.b64decode(raw).decode("utf-8")
    if not raw:
        return {}
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("JSON object expected")
    return data


def validate_event(data):
    """Doğrulanmış (temizlenmiş) olayı döner; hata durumunda ValueError."""
    event_type = data.get("event_type")
    if event_type not in router_rules.VALID_TYPES:
        raise ValueError(f"event_type must be one of {sorted(router_rules.VALID_TYPES)}")
    merchant_id = data.get("merchant_id")
    if not isinstance(merchant_id, str) or not merchant_id.strip():
        raise ValueError("merchant_id is required")
    try:
        amount = Decimal(str(data.get("amount")))
    except (InvalidOperation, TypeError):
        raise ValueError("amount must be numeric")
    if not amount.is_finite() or amount < 0:
        raise ValueError("amount must be a non-negative number")
    currency = data.get("currency", "TRY")
    if not isinstance(currency, str) or len(currency) != 3:
        raise ValueError("currency must be a 3-letter code")
    payload = data.get("payload", {})
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    sim = data.get("simulate_failure", False)
    if not isinstance(sim, bool):
        raise ValueError("simulate_failure must be boolean")
    return {
        "event_type": event_type, "merchant_id": merchant_id.strip(), "amount": amount,
        "currency": currency.upper(), "payload": payload, "simulate_failure": sim,
    }


def publish_event(data):
    ev = validate_event(data)
    event_id = str(uuid.uuid4())
    rules = router_rules.match_rules(ev["event_type"], ev["amount"])
    queues = router_rules.route_for(ev["event_type"], ev["amount"])
    created = int(time.time() * 1000)
    detail = {"event_id": event_id, **ev}
    table().put_item(Item={
        "PK": f"EVENT#{event_id}", "SK": "META", "event_id": event_id, **ev,
        "rules": rules, "queues": queues, "delivery_status": "RETRYING" if queues else "NO_ROUTE",
        "created_at": created, "entity": "EVENT",
    })
    if queues:
        out = client("events").put_events(Entries=[{
            "EventBusName": os.environ["EVENT_BUS_NAME"],
            "Source": "payhoppa.microservice",
            "DetailType": ev["event_type"],
            "Detail": json.dumps(detail, default=_default),
        }])
        if out.get("FailedEntryCount"):
            raise RuntimeError("EventBridge PutEvents failed")
    return {"event_id": event_id, "rules": rules, "queues": queues}


def create_subscription(data):
    merchant_id = data.get("merchant_id")
    channel = str(data.get("channel", "")).upper()
    target = data.get("target")
    types = data.get("event_types")
    if not isinstance(merchant_id, str) or not merchant_id.strip():
        raise ValueError("merchant_id is required")
    if channel not in CHANNELS:
        raise ValueError(f"channel must be one of {sorted(CHANNELS)}")
    if not isinstance(target, str) or not target.strip():
        raise ValueError("target is required")
    if channel == "WEBHOOK" and not target.startswith(("https://", "http://")):
        raise ValueError("WEBHOOK target must be a URL")
    if not isinstance(types, list) or not types or not all(t in router_rules.VALID_TYPES for t in types):
        raise ValueError("event_types must be a non-empty list of valid event types")
    sub_id = str(uuid.uuid4())
    item = {"PK": f"MERCHANT#{merchant_id.strip()}", "SK": f"SUB#{sub_id}", "subscription_id": sub_id,
            "merchant_id": merchant_id.strip(), "channel": channel, "target": target.strip(),
            "event_types": types, "entity": "SUBSCRIPTION"}
    table().put_item(Item=item)
    return item


def list_events():
    items, kwargs = [], {"FilterExpression": Attr("entity").eq("EVENT")}
    while True:
        r = table().scan(**kwargs)
        items.extend(r.get("Items", []))
        if "LastEvaluatedKey" not in r:
            break
        kwargs["ExclusiveStartKey"] = r["LastEvaluatedKey"]
    items.sort(key=lambda i: i.get("created_at", 0), reverse=True)
    return items[:100]


def replay_dlq():
    """DLQ mesajlarını inceler, hata bayrağını temizleyip ilgili kuyruğa geri alır."""
    dlq = os.environ["DLQ_URL"]
    sqs = client("sqs")
    replayed = []
    for _ in range(10):
        msgs = sqs.receive_message(QueueUrl=dlq, MaxNumberOfMessages=10, WaitTimeSeconds=0).get("Messages", [])
        if not msgs:
            break
        for m in msgs:
            env = json.loads(m["Body"])
            detail = env.get("detail", env)
            detail["simulate_failure"] = False
            queues = router_rules.route_for(detail.get("event_type"), detail.get("amount"))
            url = os.environ["PRIORITY_QUEUE_URL"] if router_rules.QUEUE_PRIORITY in queues \
                else os.environ["MERCHANT_QUEUE_URL"]
            env["detail"] = detail
            sqs.send_message(QueueUrl=url, MessageBody=json.dumps(env, default=_default))
            sqs.delete_message(QueueUrl=dlq, ReceiptHandle=m["ReceiptHandle"])
            if detail.get("event_id"):
                table().update_item(
                    Key={"PK": f"EVENT#{detail['event_id']}", "SK": "META"},
                    UpdateExpression="SET delivery_status = :s, simulate_failure = :f",
                    ExpressionAttributeValues={":s": "RETRYING", ":f": False})
                replayed.append(detail["event_id"])
    return {"replayed": len(replayed), "event_ids": replayed}


def lambda_handler(event, context):
    http = event.get("requestContext", {}).get("http", {})
    method = http.get("method", event.get("httpMethod", "")).upper()
    path = (event.get("rawPath") or event.get("path") or "").rstrip("/") or "/"
    if method == "OPTIONS":
        return {"statusCode": 200, "body": ""}
    try:
        if method == "POST" and path == "/events/publish":
            return response(202, publish_event(parse_body(event)))
        if method == "POST" and path == "/subscriptions":
            return response(201, create_subscription(parse_body(event)))
        if method == "GET" and path == "/events":
            return response(200, {"events": list_events()})
        if method == "POST" and path == "/dlq/replay":
            return response(200, replay_dlq())
        return response(404, {"error": "Not found"})
    except (ValueError, json.JSONDecodeError) as exc:
        return response(400, {"error": str(exc)})
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc!r}")
        return response(500, {"error": "Internal server error"})
