import json
import os
import sys
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
os.environ.update({"TABLE_NAME": "t", "EVENT_BUS_NAME": "bus", "DLQ_URL": "dlq",
                   "MERCHANT_QUEUE_URL": "mq", "PRIORITY_QUEUE_URL": "pq", "SIGNING_SECRET": "s3cret"})

import dispatcher_worker as dw  # noqa: E402
import publisher_handler as ph  # noqa: E402
import router_rules as rr  # noqa: E402


@pytest.fixture
def mocks(monkeypatch):
    tbl, events, sqs = MagicMock(), MagicMock(), MagicMock()
    events.put_events.return_value = {"FailedEntryCount": 0}
    monkeypatch.setattr(ph, "_clients", {"table": tbl, "events": events, "sqs": sqs})
    monkeypatch.setattr(dw, "_table", tbl)
    return tbl, events, sqs


def req(method, path, body=None):
    return {"requestContext": {"http": {"method": method}}, "rawPath": path,
            "body": json.dumps(body) if body is not None else None}


# --- router_rules ---
def test_settled_routes_to_merchant():
    assert rr.route_for("payment.settled", 100) == ["MerchantDeliveryQueue"]
    assert rr.route_for("settlement.completed", 5) == ["MerchantDeliveryQueue"]


def test_fraud_routes_to_priority():
    assert rr.route_for("fraud.blocked", 1) == ["PriorityAlertQueue"]


def test_high_amount_routes_both():
    assert rr.route_for("payment.settled", 10000.01) == ["MerchantDeliveryQueue", "PriorityAlertQueue"]
    assert rr.route_for("payment.settled", 10000) == ["MerchantDeliveryQueue"]


def test_unrouted_event():
    assert rr.route_for("refund.created", 50) == []


def test_retry_policy_and_dlq_threshold():
    assert rr.retry_policy("fraud.blocked", 1)["priority"] == "HIGH"
    assert rr.retry_policy("payment.settled", 1)["priority"] == "NORMAL"
    assert not rr.should_dead_letter(2) and rr.should_dead_letter(3)


# --- publisher ---
def test_options_empty_200():
    r = ph.lambda_handler(req("OPTIONS", "/events/publish"), None)
    assert r["statusCode"] == 200 and r["body"] == "" and "headers" not in r


def test_publish_ok(mocks):
    tbl, events, _ = mocks
    r = ph.lambda_handler(req("POST", "/events/publish", {
        "event_type": "payment.settled", "merchant_id": "m1", "amount": 99.5, "currency": "try"}), None)
    assert r["statusCode"] == 202
    body = json.loads(r["body"])
    assert body["queues"] == ["MerchantDeliveryQueue"]
    entry = events.put_events.call_args.kwargs["Entries"][0]
    assert entry["DetailType"] == "payment.settled" and entry["EventBusName"] == "bus"
    assert json.loads(entry["Detail"])["amount"] == 99.5
    assert tbl.put_item.call_args.kwargs["Item"]["currency"] == "TRY"


@pytest.mark.parametrize("bad", [
    {"event_type": "nope", "merchant_id": "m", "amount": 1},
    {"event_type": "payment.settled", "amount": 1},
    {"event_type": "payment.settled", "merchant_id": "m", "amount": "abc"},
    {"event_type": "payment.settled", "merchant_id": "m", "amount": -1},
    {"event_type": "payment.settled", "merchant_id": "m", "amount": 1, "simulate_failure": "yes"},
])
def test_publish_validation(mocks, bad):
    assert ph.lambda_handler(req("POST", "/events/publish", bad), None)["statusCode"] == 400


def test_invalid_json(mocks):
    e = req("POST", "/events/publish")
    e["body"] = "{bad"
    assert ph.lambda_handler(e, None)["statusCode"] == 400


def test_subscription(mocks):
    tbl, _, _ = mocks
    r = ph.lambda_handler(req("POST", "/subscriptions", {
        "merchant_id": "m1", "channel": "webhook", "target": "https://x.io/h",
        "event_types": ["payment.settled"]}), None)
    assert r["statusCode"] == 201
    assert tbl.put_item.call_args.kwargs["Item"]["channel"] == "WEBHOOK"
    bad = ph.lambda_handler(req("POST", "/subscriptions", {
        "merchant_id": "m1", "channel": "SMS", "target": "x", "event_types": ["payment.settled"]}), None)
    assert bad["statusCode"] == 400


def test_list_events(mocks):
    tbl, _, _ = mocks
    tbl.scan.return_value = {"Items": [{"event_id": "a", "created_at": 1, "amount": Decimal("5.5")},
                                       {"event_id": "b", "created_at": 2, "amount": Decimal("10")}]}
    r = ph.lambda_handler(req("GET", "/events"), None)
    ev = json.loads(r["body"])["events"]
    assert [e["event_id"] for e in ev] == ["b", "a"] and ev[0]["amount"] == 10


def test_unknown_route(mocks):
    assert ph.lambda_handler(req("GET", "/nope"), None)["statusCode"] == 404


def test_dlq_replay(mocks):
    tbl, _, sqs = mocks
    body = {"detail": {"event_id": "e1", "event_type": "fraud.blocked", "amount": 1, "simulate_failure": True}}
    sqs.receive_message.side_effect = [
        {"Messages": [{"Body": json.dumps(body), "ReceiptHandle": "rh"}]}, {}]
    r = ph.lambda_handler(req("POST", "/dlq/replay"), None)
    assert json.loads(r["body"]) == {"replayed": 1, "event_ids": ["e1"]}
    sent = sqs.send_message.call_args.kwargs
    assert sent["QueueUrl"] == "pq" and json.loads(sent["MessageBody"])["detail"]["simulate_failure"] is False
    sqs.delete_message.assert_called_once_with(QueueUrl="dlq", ReceiptHandle="rh")


# --- worker ---
def record(detail, count="1", mid="m-1"):
    return {"messageId": mid, "body": json.dumps({"detail": detail}),
            "attributes": {"ApproximateReceiveCount": count}}


DETAIL = {"event_id": "e1", "event_type": "payment.settled", "merchant_id": "m1", "amount": 10}


def test_hmac_signature():
    import hashlib
    import hmac
    sig = dw.sign("body", "k", "123")
    assert sig == hmac.new(b"k", b"123.body", hashlib.sha256).hexdigest()


def test_worker_delivers(mocks):
    tbl, _, _ = mocks
    tbl.query.return_value = {"Items": [{"channel": "WEBHOOK", "target": "https://x", "event_types": ["payment.settled"]}]}
    out = dw.lambda_handler({"Records": [record(DETAIL)]}, None)
    assert out == {"batchItemFailures": []}
    upd = tbl.update_item.call_args.kwargs
    assert upd["ExpressionAttributeValues"][":s"] == "DELIVERED"
    assert "signature=" in tbl.put_item.call_args.kwargs["Item"]["note"]


@pytest.mark.parametrize("count,status", [("1", "RETRYING"), ("2", "RETRYING"), ("3", "DLQ_FAILED")])
def test_worker_failure(mocks, count, status):
    tbl, _, _ = mocks
    out = dw.lambda_handler({"Records": [record({**DETAIL, "simulate_failure": True}, count)]}, None)
    assert out == {"batchItemFailures": [{"itemIdentifier": "m-1"}]}
    assert tbl.update_item.call_args.kwargs["ExpressionAttributeValues"][":s"] == status
