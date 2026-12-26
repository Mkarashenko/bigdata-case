"""КТ 3: пакетный расчёт. Очистка -> четыре вопроса -> витрина в out/ и MongoDB.

Запуск из корня репозитория: python batch/spark_batch_job.py
"""
import os
import subprocess
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

SRC_PATH = os.getenv("SRC_PATH", "data/events_full.csv")
MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017")
VALID_TYPES = ("view", "cart", "purchase")

SCHEMA = T.StructType([
    T.StructField("event_time", T.TimestampType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("price", T.IntegerType()),
])


def ensure_data():
    """На чистом клоне файла с данными нет (он в .gitignore): создаём генератором."""
    if SRC_PATH == "data/events_full.csv" and not os.path.exists(SRC_PATH):
        print("нет", SRC_PATH, "- запускаю генератор", flush=True)
        subprocess.run([sys.executable, "tools/generate_events.py",
                        "tools/events_config.yaml"], check=True)


def section(key):
    print(f"#@ {key}", flush=True)


def clean_steps(df):
    """Возвращает [(название фильтра, датафрейм после него), ...]."""
    s1 = df.dropDuplicates()
    s2 = s1.dropna(subset=["user_id", "event_type", "price"])
    s3 = s2.filter(F.col("price") > 0)
    s4 = s3.filter(F.col("event_type").isin(*VALID_TYPES))
    return [("dropDuplicates()", s1), ("dropna(user_id, event_type, price)", s2),
            ("price > 0", s3), ("event_type из списка", s4)]


def revenue_by_category(df):
    return (df.filter(F.col("event_type") == "purchase")
              .groupBy("category")
              .agg(F.sum("price").alias("revenue"), F.count("*").alias("orders"))
              .orderBy(F.col("revenue").desc()))


def conversion_by_category(df):
    def cnt(kind):
        return F.sum(F.when(F.col("event_type") == kind, 1).otherwise(0))
    return (df.groupBy("category")
              .agg(cnt("view").alias("views"), cnt("purchase").alias("purchases"))
              .withColumn("conversion",
                          F.when(F.col("views") > 0,
                                 F.round(F.col("purchases") / F.col("views"), 3)))
              .orderBy(F.col("conversion").desc()))


def save_to_mongo(revenue):
    from pymongo import MongoClient
    # collect() тянет всё в драйвер: можно, потому что здесь несколько строк
    rows = [r.asDict() for r in revenue.collect()]
    coll = MongoClient(MONGO_URL, serverSelectionTimeoutMS=5000).shop.revenue_by_category
    coll.delete_many({})
    coll.insert_many(rows)
    print("в MongoDB записано категорий:", len(rows))
    for d in coll.find({}, {"_id": 0}):
        print(d)


def main():
    ensure_data()
    spark = (SparkSession.builder.appName("shop-analytics").master("local[*]")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    section("schema")
    raw = spark.read.csv(SRC_PATH, header=True, schema=SCHEMA)
    raw.printSchema()

    section("cleaning")
    before = prev = raw.count()
    df = raw
    for name, df in clean_steps(raw):
        now = df.count()
        print(f"{name:36} удалено {prev - now}")
        prev = now
    print(f"очистка: было {before}, стало {prev}, удалено {before - prev}")
    df = df.cache()          # дальше по этому набору считаются все отчёты

    section("q1")
    df.groupBy("event_type").count().orderBy(F.col("count").desc()).show()

    section("q2")
    revenue = revenue_by_category(df)
    revenue.show()

    section("q3")
    (df.filter(F.col("event_type") == "view").groupBy("product_id").count()
       .orderBy(F.col("count").desc()).limit(3).show())

    section("q4")
    funnel = conversion_by_category(df)
    funnel.show()

    section("sql")
    df.createOrReplaceTempView("events")
    sql_revenue = spark.sql("""
        SELECT category, SUM(price) AS revenue, COUNT(*) AS orders
        FROM events WHERE event_type = 'purchase'
        GROUP BY category ORDER BY revenue DESC""")
    sql_funnel = spark.sql("""
        SELECT category, views, purchases,
               CASE WHEN views > 0 THEN ROUND(purchases / views, 3) END AS conversion
        FROM (SELECT category,
                     SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) AS views,
                     SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases
              FROM events GROUP BY category)
        ORDER BY conversion DESC""")
    print("вопрос 2, SQL = DataFrame:", sql_revenue.collect() == revenue.collect())
    print("вопрос 4, SQL = DataFrame:", sql_funnel.collect() == funnel.collect())

    section("out")
    out_dir = "out/revenue_by_category"
    revenue.coalesce(1).write.mode("overwrite").csv(out_dir, header=True)
    for name in sorted(os.listdir(out_dir)):
        print(name)

    section("mongo")
    save_to_mongo(revenue)
    spark.stop()


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    main()
