"""Продюсер событий магазина.

python streaming/producer.py               случайные события
python streaming/producer.py --from-csv    события из data/events_sample.csv по кругу
"""
import argparse
import csv
import itertools
import json
import os
import random
import signal
import sys
import time
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
CATALOG = [
    ("p100", "electronics", 14990), ("p101", "electronics", 34990),
    ("p205", "books", 590),         ("p206", "books", 890),
    ("p310", "clothes", 2490),      ("p400", "sports", 3290),
]
EVENT_TYPES = ["view", "view", "view", "cart", "purchase"]


def now():
    return datetime.now().isoformat(timespec="seconds")


def random_events():
    while True:
        product_id, category, price = random.choice(CATALOG)
        yield {"event_time": now(), "user_id": f"u{random.randint(1, 50):03d}",
               "event_type": random.choice(EVENT_TYPES), "product_id": product_id,
               "category": category, "price": price}


def csv_events(path="data/events_sample.csv"):
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for row in itertools.cycle(rows):
        yield dict(row, price=int(row["price"]), event_time=now())


def connect(attempts=12, pause=5):
    """Брокер внутри контейнера готов не сразу, поэтому пробуем несколько раз."""
    for i in range(1, attempts + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None)
        except KafkaError as e:
            print(f"Kafka недоступна ({type(e).__name__}), попытка {i}/{attempts}")
            time.sleep(pause)
    sys.exit("Kafka так и не ответила")


def stop(*_):
    raise KeyboardInterrupt


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from-csv", action="store_true")
    ap.add_argument("--interval", type=float, default=1.0)
    args = ap.parse_args()
    signal.signal(signal.SIGTERM, stop)

    producer = connect()
    sent = 0
    print("продюсер запущен, Ctrl+C для остановки", flush=True)
    try:
        for event in csv_events() if args.from_csv else random_events():
            # ключ user_id: события одного пользователя идут в одну партицию по порядку
            producer.send("events", key=event["user_id"], value=event)
            sent += 1
            print("->", event, flush=True)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    producer.flush()
    producer.close()
    print(f"продюсер остановлен, отправлено: {sent}", flush=True)


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    main()
