"""Консюмер: метрики магазина на лету и снимки метрик в MongoDB.

python streaming/consumer.py                              группа student01, с закладки
python streaming/consumer.py --group none --reset latest  без группы (опыт А)
"""
import argparse
import json
import os
import signal
import sys
import time
from collections import Counter, deque
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import KafkaError

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017")
WINDOW_SEC = 60


class Metrics:
    def __init__(self):
        self.counts = Counter()
        self.revenue = 0
        self.users = set()
        self.window = deque()          # (время получения, цена) покупок за минуту

    def update(self, event, now):
        self.counts[event["event_type"]] += 1
        self.users.add(event["user_id"])
        if event["event_type"] == "purchase":
            self.revenue += event["price"]
            self.window.append((now, event["price"]))
        while self.window and now - self.window[0][0] > WINDOW_SEC:
            self.window.popleft()

    @property
    def total(self):
        return sum(self.counts.values())

    @property
    def revenue_1m(self):
        return sum(price for _, price in self.window)

    def line(self):
        return (f"события: {dict(self.counts)} | выручка: {self.revenue} руб. | "
                f"за минуту: {self.revenue_1m} руб. | уникальных: {len(self.users)}")

    def document(self):
        return {"ts": datetime.now().isoformat(timespec="seconds"),
                "counts": dict(self.counts), "revenue": self.revenue,
                "revenue_1m": self.revenue_1m, "unique_users": len(self.users)}


def decode(raw):
    """Битое сообщение не должно ронять консюмер, поэтому вместо ошибки None."""
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


def connect(group, reset, attempts=12, pause=5):
    for i in range(1, attempts + 1):
        try:
            return KafkaConsumer(
                "events", bootstrap_servers=BOOTSTRAP, group_id=group,
                value_deserializer=decode,
                auto_offset_reset=reset, enable_auto_commit=group is not None)
        except KafkaError as e:
            print(f"Kafka недоступна ({type(e).__name__}), попытка {i}/{attempts}")
            time.sleep(pause)
    sys.exit("Kafka так и не ответила")


def stop(*_):
    raise KeyboardInterrupt


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--group", default="student01")
    ap.add_argument("--reset", choices=["earliest", "latest"], default="earliest")
    ap.add_argument("--no-mongo", action="store_true")
    args = ap.parse_args()
    signal.signal(signal.SIGTERM, stop)

    live = None
    if not args.no_mongo:
        from pymongo import MongoClient
        live = MongoClient(MONGO_URL, serverSelectionTimeoutMS=5000).shop.live_metrics

    group = None if args.group == "none" else args.group
    consumer = connect(group, args.reset)
    metrics, last = Metrics(), None
    print(f"консюмер запущен: group_id={group}, auto_offset_reset={args.reset}", flush=True)
    try:
        for message in consumer:
            if last is None:
                print(f"первый прочитанный офсет: {message.offset}", flush=True)
            last = message.offset
            if message.value is None:
                print(f"пропущено битое сообщение, офсет {last}", flush=True)
                continue
            metrics.update(message.value, time.time())
            print(metrics.line(), flush=True)
            if live is not None and metrics.total % 10 == 0:
                live.insert_one(metrics.document())
    except KeyboardInterrupt:
        pass
    consumer.close()                   # при закрытии фиксируется офсет группы
    print(f"консюмер остановлен, последний офсет: {last}, обработано: {metrics.total}",
          flush=True)


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    main()
