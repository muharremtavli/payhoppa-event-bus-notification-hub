# PayHoppa Event-Driven Notification Hub

A serverless, event-driven financial event router and merchant notification engine for **PayHoppa Ödeme Kuruluşu A.Ş.**. Microservices publish payment events to a central Amazon EventBridge bus; content-based rules route them to SQS queues, and a worker Lambda delivers HMAC-SHA256 signed notifications with automatic retry, dead-letter handling and one-click replay.

![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![AWS SAM](https://img.shields.io/badge/AWS-SAM-FF9900?logo=amazonaws&logoColor=white)
![EventBridge](https://img.shields.io/badge/Amazon-EventBridge-E7157B?logo=amazonaws&logoColor=white)
![SQS](https://img.shields.io/badge/Amazon-SQS-FF4F8B?logo=amazonaws&logoColor=white)
![DynamoDB](https://img.shields.io/badge/Amazon-DynamoDB-4053D6?logo=amazondynamodb&logoColor=white)
![GitHub Actions CI](https://img.shields.io/badge/GitHub_Actions-CI-2088FF?logo=githubactions&logoColor=white)

All resources run in **`eu-central-1`** and are sized to stay within the AWS Always Free tier (DynamoDB 5 RCU / 5 WCU provisioned, Lambda 128 MB, SQS standard queues).

## Architecture

```mermaid
flowchart LR
    C[Microservices / Dashboard] -->|HTTPS, CORS| P["EventPublisherFunction<br/>(Function URL, AuthType NONE)"]
    P -->|PutItem| T[("EventDeliveryTable<br/>PK / SK")]
    P -->|PutEvents| B{{PayHoppaEventBus}}
    B -->|"payment.settled / settlement.completed"| R1[PaymentSettledRule]
    B -->|"fraud.blocked OR amount > 10000"| R2[HighRiskSecurityRule]
    R1 --> Q1[MerchantDeliveryQueue]
    R2 --> Q2[PriorityAlertQueue]
    Q1 --> W["DeliveryWorkerFunction<br/>ReportBatchItemFailures"]
    Q2 --> W
    W -->|"HMAC-SHA256 signed delivery,<br/>attempt log, status"| T
    Q1 -. "maxReceiveCount 3" .-> D[NotificationDLQ]
    Q2 -. "maxReceiveCount 3" .-> D
    P -->|"POST /dlq/replay<br/>simulate_failure=false"| Q1
    D --> P
```

### Flow summary

1. **Ingest** – `EventPublisherFunction` validates the event, stores it in DynamoDB (`PK=EVENT#<id>`, `SK=META`) and publishes it to the custom bus `PayHoppaEventBus`.
2. **Content-based routing** – two `AWS::Events::Rule` resources:
   - `PaymentSettledRule`: `detail-type` ∈ {`payment.settled`, `settlement.completed`} → `MerchantDeliveryQueue`
   - `HighRiskSecurityRule`: `detail-type` = `fraud.blocked` **or** `detail.amount > 10000` (numeric match) → `PriorityAlertQueue`
   - **Fan-out:** a `payment.settled` event with `amount > 10000` matches both rules and lands in **both** queues.
3. **Delivery** – `DeliveryWorkerFunction` (SQS event source mapping on both queues, `ReportBatchItemFailures`) looks up merchant subscriptions, computes an HMAC-SHA256 signature over `"<timestamp>.<body>"` and records the attempt (simulated delivery, no outbound network call). Status is written to DynamoDB as `DELIVERED`.
4. **Retry & DLQ** – when `simulate_failure: true`, the worker raises a delivery error. Because of partial batch responses, **only the failing message** is returned in `batchItemFailures` and retried; successful messages in the same batch are not re-processed. Status is `RETRYING` on attempts 1–2 and `DLQ_FAILED` on the 3rd receive, after which SQS moves the message to `NotificationDLQ` (`maxReceiveCount: 3`).
5. **Replay** – `POST /dlq/replay` drains `NotificationDLQ`, sets `simulate_failure=false` on each event, re-sends it to the correct work queue (priority queue if the high-risk rule matches, otherwise the merchant queue) and deletes it from the DLQ. The event is then delivered (`DELIVERED`) instead of looping forever.

### Signature verification (receiver side)

Each delivery is signed as `HMAC_SHA256(secret, f"{timestamp}.{json_body}")` (hex digest, `json_body` serialized with sorted keys). A merchant verifies by recomputing the digest with the shared secret and comparing in constant time (`hmac.compare_digest`).

## Live AWS Environment (`eu-central-1`)

| Item | Value |
|---|---|
| Stack name | `payhoppa-event-hub-stack` |
| Event bus | `PayHoppaEventBus` |
| API URL | `https://ic6j5zphwvkqtrxuamllruxevi0saxwj.lambda-url.eu-central-1.on.aws` |
| Signing secret | `<your-hmac-signing-secret>` (SAM parameter `SigningSecret`, `NoEcho`) |

> **Security note:** never commit the real signing secret. Pass it at deploy time via `--parameter-overrides`. For production, move it to AWS Secrets Manager / SSM Parameter Store (SecureString). The Function URL is intentionally public (`AuthType: NONE`) for this demo — put an authorizer or API key in front of it before real use.

> **Tip:** copy the URL from the stack output `EventHubApiUrl` rather than typing it — a single wrong character in a Function URL host returns `403 AccessDeniedException`.

## API Endpoints

Base URL: the `EventHubApiUrl` output. CORS headers are added by the Function URL configuration (`AllowOrigins/Methods/Headers: ["*"]`); `OPTIONS` requests return an empty `200`.

| Method | Path | Description | Success |
|---|---|---|---|
| `POST` | `/events/publish` | Validate, persist and publish an event. Body: `event_type`, `merchant_id`, `amount`, `currency`, `payload`, `simulate_failure` | `202` `{event_id, rules, queues}` |
| `POST` | `/subscriptions` | Register a merchant target. Body: `merchant_id`, `channel` (`WEBHOOK`/`EMAIL`/`SLACK`), `target`, `event_types[]` | `201` |
| `GET` | `/events` | List the latest 100 events with matched rules, queues and delivery status (`DELIVERED`, `RETRYING`, `DLQ_FAILED`, `NO_ROUTE`) | `200` |
| `POST` | `/dlq/replay` | Re-drive DLQ messages to their work queues | `200` `{replayed, event_ids}` |
| `OPTIONS` | any | CORS preflight, empty body | `200` |

Valid `event_type` values: `payment.settled`, `settlement.completed`, `fraud.blocked`, `payment.failed`, `refund.created`. Invalid input returns `400 {"error": ...}`; unknown routes return `404`.

```bash
curl -X POST "$API_URL/events/publish" -H "Content-Type: application/json" \
  -d '{"event_type":"payment.settled","merchant_id":"merchant-001","amount":250,"currency":"TRY","payload":{}}'
```

## Verification

### Live scenarios (executed against the deployed stack)

| # | Scenario | Rules matched | Queue(s) | Final status |
|---|---|---|---|---|
| 1 | `payment.settled`, 250 TRY | `PaymentSettledRule` | `MerchantDeliveryQueue` | `DELIVERED` |
| 2 | `fraud.blocked`, 250 TRY | `HighRiskSecurityRule` | `PriorityAlertQueue` | `DELIVERED` |
| 3 | `payment.settled`, 15000 TRY (fan-out) | `PaymentSettledRule` + `HighRiskSecurityRule` | `MerchantDeliveryQueue` + `PriorityAlertQueue` | `DELIVERED` |
| 4 | `payment.settled`, `simulate_failure: true` | `PaymentSettledRule` | `MerchantDeliveryQueue` → 3 attempts → `NotificationDLQ` | `RETRYING` → `DLQ_FAILED` → (replay) → `DELIVERED` |

> **Note on timing (scenario 4):** a message only reaches `NotificationDLQ` after its visibility timeout (30 s) expires following the 3rd failed receive, so `DLQ_FAILED` is visible about 1–2 minutes after publishing, and `POST /dlq/replay` may return `{"replayed": 0}` for another ~1 minute until SQS actually moves the message. Calling replay again picks it up (observed: `replayed: 1` → `DELIVERED`).

### Local checks

| Check | Result |
|---|---|
| `pytest backend/tests` | 22 passed |
| `node --check frontend/app.js` | OK |
| `sam validate --lint -t infrastructure/template.yaml --region eu-central-1` | valid SAM template |

## Local Setup, Deployment & Frontend

Prerequisites: Python 3.12, Node.js, AWS CLI with credentials, AWS SAM CLI, Docker (for `--use-container`).

```bash
pip install -r backend/requirements-dev.txt
pytest backend/tests -v
node --check frontend/app.js

sam validate --lint -t infrastructure/template.yaml --region eu-central-1
sam build -t infrastructure/template.yaml --use-container
sam deploy --stack-name payhoppa-event-hub-stack --region eu-central-1 \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides SigningSecret="<your-secret>" \
  --resolve-s3 --no-confirm-changeset
```

Run the dashboard locally and paste the `EventHubApiUrl` stack output into the connection box (trailing `/` is trimmed automatically):

```bash
python -m http.server 8084 --directory frontend
# open http://localhost:8084
```

The dashboard (green/cream theme, UTF-8) offers one-click event simulators (`payment.settled`, `fraud.blocked`, `simulate_failure`), subscription registration, a routing rules overview, and a delivery-monitoring table with a **DLQ Replay** button.

Stack outputs: `EventHubApiUrl`, `EventBusName`, `DeliveryQueueUrl`, `DlqUrl`, `TableName`.

## Project Structure

```
payhoppa-event-bus-notification-hub/
├── .github/workflows/ci.yml        # GitHub Actions CI
├── backend/
│   ├── requirements-dev.txt
│   ├── src/
│   │   ├── publisher_handler.py    # Function URL API + EventBridge publisher + DLQ replay
│   │   ├── dispatcher_worker.py    # SQS worker, HMAC-SHA256 signing, retry/DLQ status
│   │   └── router_rules.py         # Routing and retry rules
│   └── tests/test_event_hub.py     # pytest unit tests (22)
├── frontend/
│   ├── index.html                  # Dashboard
│   └── app.js
├── infrastructure/template.yaml    # AWS SAM template
└── .gitignore
```

## CI/CD

`.github/workflows/ci.yml` runs on every `push` and `pull_request`:

1. Set up Python 3.12 and Node.js 20
2. Install dependencies (`backend/requirements-dev.txt`, `aws-sam-cli`)
3. `pytest backend/tests -v`
4. `sam validate --lint -t infrastructure/template.yaml --region eu-central-1`
5. `node --check frontend/app.js`

> To show a live status badge, add `![CI](https://github.com/<owner>/<repo>/actions/workflows/ci.yml/badge.svg)` once the repository is pushed to GitHub.
