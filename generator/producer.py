import json
import random
import time
import uuid
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

# ── configuration ──────────────────────────────────────────────
KAFKA_BROKER = "localhost:9092"
TOPICS = ["orders", "clicks", "returns"]

CATEGORIES = ["electronics", "clothing", "books", "home", "sports", "beauty"]
PRODUCTS = {
    "electronics": ["laptop", "headphones", "phone", "tablet", "monitor"],
    "clothing":    ["t-shirt", "jeans", "jacket", "sneakers", "dress"],
    "books":       ["fiction", "science", "history", "cooking", "travel"],
    "home":        ["lamp", "cushion", "rug", "curtains", "plant pot"],
    "sports":      ["yoga mat", "dumbbells", "running shoes", "bicycle", "tent"],
    "beauty":      ["moisturiser", "lipstick", "shampoo", "perfume", "serum"],
}
PRICE_RANGE = {
    "electronics": (50, 1500),
    "clothing":    (15, 200),
    "books":       (8, 40),
    "home":        (10, 300),
    "sports":      (20, 500),
    "beauty":      (5, 120),
}

# ── kafka producer setup ────────────────────────────────────────
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

def make_order():
    category = random.choice(CATEGORIES)
    product  = random.choice(PRODUCTS[category])
    lo, hi   = PRICE_RANGE[category]
    quantity = random.randint(1, 4)
    return {
        "event_id":    str(uuid.uuid4()),
        "event_type":  "order",
        "event_ts":    datetime.utcnow().isoformat(),
        "customer_id": str(uuid.uuid4()),
        "product_id":  str(uuid.uuid4()),
        "product_name": product,
        "category":    category,
        "quantity":    quantity,
        "unit_price":  round(random.uniform(lo, hi), 2),
        "amount":      round(random.uniform(lo, hi) * quantity, 2),
        "status":      random.choices(
                           ["completed", "pending", "cancelled"],
                           weights=[70, 20, 10]
                       )[0],
    }

def make_click():
    category = random.choice(CATEGORIES)
    product  = random.choice(PRODUCTS[category])
    return {
        "event_id":    str(uuid.uuid4()),
        "event_type":  "click",
        "event_ts":    datetime.utcnow().isoformat(),
        "customer_id": str(uuid.uuid4()),
        "product_id":  str(uuid.uuid4()),
        "product_name": product,
        "category":    category,
        "page":        random.choice(["product_detail", "search", "homepage", "category"]),
        "session_id":  str(uuid.uuid4()),
        "device":      random.choice(["mobile", "desktop", "tablet"]),
    }

def make_return():
    category = random.choice(CATEGORIES)
    lo, hi   = PRICE_RANGE[category]
    return {
        "event_id":    str(uuid.uuid4()),
        "event_type":  "return",
        "event_ts":    datetime.utcnow().isoformat(),
        "customer_id": str(uuid.uuid4()),
        "order_id":    str(uuid.uuid4()),
        "product_id":  str(uuid.uuid4()),
        "category":    category,
        "refund_amount": round(random.uniform(lo, hi), 2),
        "reason":      random.choice([
                           "defective", "wrong item", "not as described",
                           "changed mind", "too large", "too small"
                       ]),
    }

EVENT_GENERATORS = {
    "orders":  (make_order,  0.60),   # 60% of events are orders
    "clicks":  (make_click,  0.30),   # 30% are clicks
    "returns": (make_return, 0.10),   # 10% are returns
}

# ── main loop ───────────────────────────────────────────────────
def run():
    topics  = list(EVENT_GENERATORS.keys())
    weights = [EVENT_GENERATORS[t][1] for t in topics]

    print(f"🚀  Producer started — streaming to {KAFKA_BROKER}")
    print(f"    Topics: {topics}")
    print(f"    Press Ctrl+C to stop\n")

    count = 0
    while True:
        topic      = random.choices(topics, weights=weights)[0]
        event_fn   = EVENT_GENERATORS[topic][0]
        event      = event_fn()
        event_key  = event["customer_id"]

        producer.send(topic, key=event_key, value=event)
        count += 1

        print(f"[{count:>6}] → {topic:<8}  "
              f"{event.get('category',''):<12}  "
              f"{event.get('product_name', event.get('reason',''))}")

        # flush every 10 events so they land in Kafka immediately
        if count % 10 == 0:
            producer.flush()

        # realistic pace: 1–3 events per second
        time.sleep(random.uniform(0.3, 1.0))

if __name__ == "__main__":
    try:
        run()
    except KeyboardInterrupt:
        print("\nStopping producer...")
        producer.flush()
        producer.close()
        print("Producer stopped cleanly.")