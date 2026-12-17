"""Olay tipi ve tutar bazlı yönlendirme ve yeniden deneme kuralları."""
from decimal import Decimal

HIGH_AMOUNT_THRESHOLD = Decimal("10000")
SETTLED_TYPES = {"payment.settled", "settlement.completed"}
CRITICAL_TYPES = {"fraud.blocked"}
VALID_TYPES = SETTLED_TYPES | CRITICAL_TYPES | {"payment.failed", "refund.created"}
MAX_ATTEMPTS = 3

QUEUE_MERCHANT = "MerchantDeliveryQueue"
QUEUE_PRIORITY = "PriorityAlertQueue"


def match_rules(event_type, amount):
    """EventBridge kurallarını yerelde taklit eder; eşleşen kural adlarını döner."""
    rules = []
    if event_type in SETTLED_TYPES:
        rules.append("PaymentSettledRule")
    if event_type in CRITICAL_TYPES or Decimal(str(amount or 0)) > HIGH_AMOUNT_THRESHOLD:
        rules.append("HighRiskSecurityRule")
    return rules


def route_for(event_type, amount):
    """Hedef kuyrukları döner (kural eşleşmesine göre)."""
    mapping = {"PaymentSettledRule": QUEUE_MERCHANT, "HighRiskSecurityRule": QUEUE_PRIORITY}
    return [mapping[r] for r in match_rules(event_type, amount)]


def retry_policy(event_type, amount):
    """Kritik olaylar daha kısa aralıkla denenir."""
    critical = event_type in CRITICAL_TYPES or Decimal(str(amount or 0)) > HIGH_AMOUNT_THRESHOLD
    return {
        "max_attempts": MAX_ATTEMPTS,
        "backoff_seconds": 5 if critical else 30,
        "priority": "HIGH" if critical else "NORMAL",
    }


def should_dead_letter(receive_count):
    return receive_count >= MAX_ATTEMPTS
