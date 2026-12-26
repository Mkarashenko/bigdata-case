import csv
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SAMPLE = ROOT / "data" / "events_sample.csv"
sys.path[:0] = [str(ROOT / "batch"), str(ROOT / "streaming")]


def read_sample():
    with SAMPLE.open(encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_sample_data_is_readable():
    """Данные кейса на месте и имеют ожидаемые колонки."""
    rows = read_sample()
    assert len(rows) == 8
    assert set(rows[0]) >= {"user_id", "event_type", "price"}


def test_prices_are_positive():
    assert all(int(r["price"]) > 0 for r in read_sample())


def test_metrics_window_drops_old_purchases():
    """Выручка за минуту забывает старые покупки, общая выручка помнит всё."""
    from consumer import Metrics
    m = Metrics()
    m.update({"event_type": "purchase", "user_id": "u1", "price": 100}, now=0)
    m.update({"event_type": "purchase", "user_id": "u2", "price": 50}, now=30)
    m.update({"event_type": "view", "user_id": "u1", "price": 100}, now=70)
    assert (m.revenue, m.revenue_1m, len(m.users), m.total) == (150, 50, 2, 3)


def test_broken_message_is_skipped():
    from consumer import decode
    assert decode(b'{"price": 1}') == {"price": 1}
    assert decode(b"not json") is None


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()


def test_cleaning_removes_each_kind_of_dirt(spark):
    from spark_batch_job import SCHEMA, clean_steps
    from datetime import datetime
    t = datetime(2026, 2, 2, 10)
    good = (t, "u1", "view", "p100", "electronics", 100)
    rows = [good, good,                                    # дубликат
            (t, None, "view", "p100", "electronics", 100),
            (t, "u2", "view", "p100", "electronics", None),
            (t, "u3", "view", "p100", "electronics", -5),
            (t, "u4", "view", "p100", "electronics", 0),
            (t, "u5", "veiw", "p100", "electronics", 100)]
    counts = [df.count() for _, df in clean_steps(spark.createDataFrame(rows, SCHEMA))]
    assert counts == [6, 4, 2, 1]


def test_conversion_without_views_is_null(spark):
    from spark_batch_job import SCHEMA, conversion_by_category
    from datetime import datetime
    df = spark.createDataFrame(
        [(datetime(2026, 2, 2), "u1", "purchase", "p1", "books", 10)], SCHEMA)
    assert conversion_by_category(df).first()["conversion"] is None
