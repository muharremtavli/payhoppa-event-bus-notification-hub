# PayHoppa Event-Driven Notification Hub

**PayHoppa Ödeme Kuruluşu A.Ş.** için geliştirilmiş, sunucusuz (serverless) ve olay güdümlü bir merkezi finansal olay yönlendiricisi ile üye işyeri bildirim motoru. Mikroservisler ödeme olaylarını merkezi bir Amazon EventBridge yoluna yayınlar. İçerik tabanlı kurallar olayları SQS kuyruklarına yönlendirir. Worker Lambda ise HMAC-SHA256 imzalı bildirimleri teslim eder; hatalı teslimatlar otomatik olarak yeniden denenir, ölü mektup kuyruğuna (DLQ) düşer ve tek tıkla yeniden işlenebilir.

![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![AWS SAM](https://img.shields.io/badge/AWS-SAM-FF9900?logo=amazonaws&logoColor=white)
![EventBridge](https://img.shields.io/badge/Amazon-EventBridge-E7157B?logo=amazonaws&logoColor=white)
![SQS](https://img.shields.io/badge/Amazon-SQS-FF4F8B?logo=amazonaws&logoColor=white)
![DynamoDB](https://img.shields.io/badge/Amazon-DynamoDB-4053D6?logo=amazondynamodb&logoColor=white)
![GitHub Actions CI](https://img.shields.io/badge/GitHub_Actions-CI-2088FF?logo=githubactions&logoColor=white)

Tüm kaynaklar **`eu-central-1`** bölgesinde çalışır ve AWS Always Free sınırları içinde kalacak şekilde boyutlandırılmıştır (DynamoDB 5 RCU / 5 WCU provisioned, Lambda 128 MB, standart SQS kuyrukları).

## Mimari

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

### Akışın özeti

1. **Kabul** – `EventPublisherFunction` olayı doğrular, DynamoDB'ye kaydeder (`PK=EVENT#<id>`, `SK=META`) ve `PayHoppaEventBus` özel olay yoluna yayınlar.
2. **İçerik tabanlı yönlendirme** – İki adet `AWS::Events::Rule` kaynağı vardır:
   - `PaymentSettledRule`: `detail-type` değeri `payment.settled` veya `settlement.completed` olan olaylar → `MerchantDeliveryQueue`
   - `HighRiskSecurityRule`: `detail-type` değeri `fraud.blocked` **veya** `detail.amount > 10000` (sayısal eşleşme) olan olaylar → `PriorityAlertQueue`
   - **Fan-out:** tutarı `10000` üzerinde olan bir `payment.settled` olayı her iki kuralla da eşleşir ve **iki kuyruğa birden** düşer.
3. **Teslimat** – `DeliveryWorkerFunction` (her iki kuyrukta SQS event source mapping, `ReportBatchItemFailures` açık) üye işyeri aboneliklerini sorgular, `"<timestamp>.<body>"` üzerinden HMAC-SHA256 imzası hesaplar ve denemeyi kaydeder (teslimat simüle edilir, dışarıya ağ çağrısı yapılmaz). Durum DynamoDB'ye `DELIVERED` olarak yazılır.
4. **Yeniden deneme ve DLQ** – `simulate_failure: true` olduğunda worker bir teslimat hatası fırlatır. Kısmi parti yanıtı (partial batch response) sayesinde `batchItemFailures` içinde **yalnızca hatalı mesaj** döner ve yeniden denenir; aynı partideki başarılı mesajlar tekrar işlenmez. Durum 1. ve 2. denemede `RETRYING`, 3. alımda `DLQ_FAILED` olur; ardından SQS mesajı `NotificationDLQ` kuyruğuna taşır (`maxReceiveCount: 3`).
5. **Replay** – `POST /dlq/replay`, `NotificationDLQ` kuyruğunu boşaltır; her olayda `simulate_failure` bayrağını `false` yapar, olayı doğru işleme kuyruğuna geri gönderir (yüksek risk kuralı eşleşiyorsa öncelik kuyruğuna, aksi halde üye işyeri kuyruğuna) ve DLQ'dan siler. Böylece olay sonsuz döngüye girmeden `DELIVERED` durumuna ulaşır.

### İmza doğrulama (alıcı tarafı)

Her teslimat `HMAC_SHA256(secret, f"{timestamp}.{json_body}")` şeklinde imzalanır (hex özet; `json_body` anahtarları sıralı olarak serileştirilir). Üye işyeri, paylaşılan gizli anahtarla özeti yeniden hesaplar ve sabit zamanlı karşılaştırma (`hmac.compare_digest`) ile doğrular.

## Canlı AWS Ortamı (`eu-central-1`)

| Öğe | Değer |
|---|---|
| Stack adı | `payhoppa-event-hub-stack` |
| Olay yolu (event bus) | `PayHoppaEventBus` |
| API URL | `https://ic6j5zphwvkqtrxuamllruxevi0saxwj.lambda-url.eu-central-1.on.aws` |
| İmzalama anahtarı | `<your-hmac-signing-secret>` (SAM parametresi `SigningSecret`, `NoEcho`) |

> **Güvenlik notu:** Gerçek imzalama anahtarını asla depoya eklemeyin; dağıtım sırasında `--parameter-overrides` ile verin. Üretimde anahtarı AWS Secrets Manager veya SSM Parameter Store (SecureString) içine taşıyın. Function URL, bu demo için bilinçli olarak herkese açıktır (`AuthType: NONE`); gerçek kullanımdan önce önüne bir yetkilendirici veya API anahtarı koyun.

> **İpucu:** URL'yi elle yazmak yerine stack çıktısındaki `EventHubApiUrl` değerinden kopyalayın. Function URL host adındaki tek bir yanlış karakter `403 AccessDeniedException` hatasına yol açar.

## API Uç Noktaları

Temel URL: `EventHubApiUrl` çıktısı. CORS başlıklarını Function URL yapılandırması ekler (`AllowOrigins/Methods/Headers: ["*"]`); `OPTIONS` istekleri boş gövdeyle `200` döner.

| Metot | Yol | Açıklama | Başarılı yanıt |
|---|---|---|---|
| `POST` | `/events/publish` | Olayı doğrular, kaydeder ve yayınlar. Gövde: `event_type`, `merchant_id`, `amount`, `currency`, `payload`, `simulate_failure` | `202` `{event_id, rules, queues}` |
| `POST` | `/subscriptions` | Üye işyeri hedefini kaydeder. Gövde: `merchant_id`, `channel` (`WEBHOOK`/`EMAIL`/`SLACK`), `target`, `event_types[]` | `201` |
| `GET` | `/events` | Son 100 olayı, eşleşen kurallar, kuyruklar ve teslimat durumuyla (`DELIVERED`, `RETRYING`, `DLQ_FAILED`, `NO_ROUTE`) listeler | `200` |
| `POST` | `/dlq/replay` | DLQ mesajlarını ilgili işleme kuyruklarına yeniden alır | `200` `{replayed, event_ids}` |
| `OPTIONS` | herhangi | CORS ön kontrolü, boş gövde | `200` |

Geçerli `event_type` değerleri: `payment.settled`, `settlement.completed`, `fraud.blocked`, `payment.failed`, `refund.created`. Geçersiz girdi `400 {"error": ...}`, bilinmeyen yol `404` döner.

```bash
curl -X POST "$API_URL/events/publish" -H "Content-Type: application/json" \
  -d '{"event_type":"payment.settled","merchant_id":"merchant-001","amount":250,"currency":"TRY","payload":{}}'
```

## Doğrulama

### Canlı senaryolar (dağıtılmış stack üzerinde çalıştırıldı)

| # | Senaryo | Eşleşen kurallar | Kuyruk(lar) | Nihai durum |
|---|---|---|---|---|
| 1 | `payment.settled`, 250 TRY | `PaymentSettledRule` | `MerchantDeliveryQueue` | `DELIVERED` |
| 2 | `fraud.blocked`, 250 TRY | `HighRiskSecurityRule` | `PriorityAlertQueue` | `DELIVERED` |
| 3 | `payment.settled`, 15000 TRY (fan-out) | `PaymentSettledRule` + `HighRiskSecurityRule` | `MerchantDeliveryQueue` + `PriorityAlertQueue` | `DELIVERED` |
| 4 | `payment.settled`, `simulate_failure: true` | `PaymentSettledRule` | `MerchantDeliveryQueue` → 3 deneme → `NotificationDLQ` | `RETRYING` → `DLQ_FAILED` → (replay) → `DELIVERED` |

> **Zamanlama notu (senaryo 4):** Mesaj, 3. başarısız alımdan sonra görünürlük zaman aşımı (30 sn) dolmadan `NotificationDLQ` kuyruğuna taşınmaz. Bu yüzden `DLQ_FAILED` durumu yayından yaklaşık 1–2 dakika sonra görünür; SQS mesajı gerçekten taşıyana kadar `POST /dlq/replay` yaklaşık bir dakika daha `{"replayed": 0}` dönebilir. Replay'i tekrar çağırmak mesajı yakalar (gözlem: `replayed: 1` → `DELIVERED`).

### Yerel kontroller

| Kontrol | Sonuç |
|---|---|
| `pytest backend/tests` | 22 passed |
| `node --check frontend/app.js` | OK |
| `sam validate --lint -t infrastructure/template.yaml --region eu-central-1` | geçerli SAM şablonu |

## Yerel Kurulum, Dağıtım ve Frontend

Gereksinimler: Python 3.12, Node.js, kimlik bilgileri yapılandırılmış AWS CLI, AWS SAM CLI, Docker (`--use-container` için).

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

Kontrol panelini yerelde çalıştırın ve `EventHubApiUrl` stack çıktısını bağlantı kutusuna yapıştırın (sondaki `/` karakteri otomatik temizlenir):

```bash
python -m http.server 8084 --directory frontend
# http://localhost:8084 adresini açın
```

Panel (yeşil-krem tema, UTF-8) şunları sunar: tek tıkla olay simülatörleri (`payment.settled`, `fraud.blocked`, `simulate_failure`), abonelik kaydı, yönlendirme kuralları özeti ve **DLQ Yeniden İşle (Replay)** butonlu teslimat izleme tablosu.

Stack çıktıları: `EventHubApiUrl`, `EventBusName`, `DeliveryQueueUrl`, `DlqUrl`, `TableName`.

## Proje Yapısı

```
payhoppa-event-bus-notification-hub/
├── .github/workflows/ci.yml        # GitHub Actions CI
├── backend/
│   ├── requirements-dev.txt
│   ├── src/
│   │   ├── publisher_handler.py    # Function URL API + EventBridge yayıncısı + DLQ replay
│   │   ├── dispatcher_worker.py    # SQS worker, HMAC-SHA256 imzalama, retry/DLQ durumu
│   │   └── router_rules.py         # Yönlendirme ve yeniden deneme kuralları
│   └── tests/test_event_hub.py     # pytest birim testleri (22)
├── frontend/
│   ├── index.html                  # Kontrol paneli
│   └── app.js
├── infrastructure/template.yaml    # AWS SAM şablonu
└── .gitignore
```

## CI/CD

`.github/workflows/ci.yml` her `push` ve `pull_request` olayında çalışır:

1. Python 3.12 ve Node.js 20 kurulumu
2. Bağımlılıkların kurulumu (`backend/requirements-dev.txt`, `aws-sam-cli`)
3. `pytest backend/tests -v`
4. `sam validate --lint -t infrastructure/template.yaml --region eu-central-1`
5. `node --check frontend/app.js`

> Canlı durum rozeti göstermek için depoyu GitHub'a gönderdikten sonra `![CI](https://github.com/<owner>/<repo>/actions/workflows/ci.yml/badge.svg)` satırını ekleyin.
