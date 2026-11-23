import argparse
import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "server_logs_topic"

SERVICES = ["auth-service", "payment-service", "orders-service", "search-service", "web-app", "inventory-service"]
ENDPOINTS = ["/login", "/checkout", "/api/data", "/orders", "/search", "/profile"]
ERROR_TYPES = ["Timeout", "AuthFailure", "ConnectionReset", "DatabaseError", "RateLimitExceeded"]
DEVICES = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Safari/537.36",
    "Mozilla/5.0 (Linux; Android 13) Mobile Firefox/119.0",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) Mobile/15E148"
]

STATUS_WEIGHTS = {200: 70, 201: 8, 301: 2, 400: 5, 401: 3, 404: 4, 500: 5, 503: 3}


def make_event() -> dict:
    status = random.choices(list(STATUS_WEIGHTS), weights=STATUS_WEIGHTS.values())[0]
    is_err = status >= 400
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": random.choice(SERVICES),
        "endpoint": random.choice(ENDPOINTS),
        "status_code": status,
        "response_time_ms": random.randint(800, 4500) if status >= 500 else random.randint(20, 400),
        "error_type": random.choice(ERROR_TYPES) if is_err else "None",
        "device_info": random.choice(DEVICES),
        "user_id": random.randint(1000, 9999),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=int, default=0)
    parser.add_argument("--count", type=int, default=500000)
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=10,
        linger_ms=50,
        batch_size=65536,
        compression_type="gzip",
    )

    sent = 0
    start_time = time.time()
    print(f"[+] Sending {args.count} logs to {TOPIC} on {BOOTSTRAP}...")
    try:
        while args.count == 0 or sent < args.count:
            event = make_event()
            producer.send(TOPIC, key=event["service"], value=event)
            sent += 1
            if sent % 50000 == 0:
                elapsed = round(time.time() - start_time, 2)
                print(f"[+] Sent {sent} events ({elapsed}s)...")
            if args.rate > 0:
                time.sleep(1 / args.rate)
    except KeyboardInterrupt:
        print("\n[!] Stopped manually...")
    except KafkaError as e:
        print(f"\n[X] Kafka error: {e}")
    finally:
        producer.flush()
        producer.close()
        total_time = round(time.time() - start_time, 2)
        print(f"[✔] Done. Total sent: {sent} in {total_time}s")


if __name__ == "__main__":
    main()