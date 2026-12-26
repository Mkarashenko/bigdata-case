"""Генератор кликстрима магазина с воронкой view -> cart -> purchase и «грязью».

Запуск из корня репозитория:
    python tools/generate_events.py tools/events_config.yaml
"""
import csv
import random
import sys
from collections import Counter
from datetime import datetime, timedelta

import yaml

FIELDS = ["event_time", "user_id", "event_type", "product_id", "category", "price"]
TYPOS = ["veiw", "purchse", "click", "VIEW", ""]


def clean_events(cfg, rnd):
    start = datetime.fromisoformat(cfg["start"])
    vol, funnel = cfg["volume"], cfg["funnel"]
    catalog = cfg["catalog"]
    weights = [c[3] for c in catalog]
    rows = []
    for _ in range(vol["sessions"]):
        user = f"u{rnd.randint(1, vol['users']):04d}"
        # треугольное распределение часов: пик активности вечером
        t = start + timedelta(days=rnd.randrange(cfg["days"]),
                              seconds=int(rnd.triangular(0, 86399, 72000)))
        for _ in range(rnd.randint(1, vol["max_views"])):
            product, category, price, _w = rnd.choices(catalog, weights)[0]

            def emit(kind):
                rows.append([t.isoformat(sep=" "), user, kind, product, category, price])

            emit("view")
            t += timedelta(seconds=rnd.randint(5, 180))
            if rnd.random() < funnel["cart_prob"] * funnel["category_cart_boost"][category]:
                emit("cart")
                t += timedelta(seconds=rnd.randint(5, 300))
                if rnd.random() < funnel["purchase_prob"]:
                    emit("purchase")
                    t += timedelta(seconds=rnd.randint(5, 60))
    return rows


def add_dirt(rows, dirt, rnd):
    """Портит строки на месте и добавляет полные дубликаты. Возвращает отчёт."""
    base, report = len(rows), {}
    # сначала дубликаты: часть копий потом испортится и перестанет быть дублем
    n = int(base * dirt["duplicates"])
    rows.extend(list(r) for r in rnd.sample(rows, n))
    report["duplicates"] = n

    def spoil(name, column, make):
        k = int(base * dirt[name])
        for i in rnd.sample(range(len(rows)), k):
            rows[i][column] = make(rows[i][column])
        report[name] = k

    spoil("empty_user", 1, lambda v: "")
    spoil("typo_event_type", 2, lambda v: rnd.choice(TYPOS))
    spoil("empty_price", 5, lambda v: "")
    spoil("negative_price", 5, lambda v: -abs(v) if v != "" else -1)
    spoil("zero_price", 5, lambda v: 0)
    return report


def main(config_path):
    with open(config_path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    rnd = random.Random(cfg["seed"])
    rows = clean_events(cfg, rnd)
    report = add_dirt(rows, cfg["dirt"], rnd)
    rows.sort(key=lambda r: r[0])
    with open(cfg["output"], "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(FIELDS)
        w.writerows(rows)
    print(f"файл {cfg['output']}: {len(rows)} строк")
    for kind, n in Counter(r[2] or "(пусто)" for r in rows).most_common():
        print(f"  {kind:10} {n}")
    print("подмешано грязи:")
    for kind, n in report.items():
        print(f"  {kind:16} {n}")
    print(f"  {'всего':16} {sum(report.values())}")


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    main(sys.argv[1] if len(sys.argv) > 1 else "tools/events_config.yaml")
