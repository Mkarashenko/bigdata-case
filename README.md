# bigdata-case

Мини-конвейер данных интернет-магазина: Kafka, Spark, MongoDB, Redis, HDFS.

**Автор:** Каращенко Михаил Сергеевич, группа 2ВПИ1.25. Проект выполнен индивидуально.

## Что нужно

- Docker с Compose, контейнерам доступно не меньше 4 ГБ памяти;
- Python 3.10+ на компьютере нужен только для `tools/run_kt.py`.

Java, Spark и библиотеки ставить не надо, они внутри контейнера `app`.

## Запуск

Все команды выполняются из корня репозитория.

```bash
docker compose up -d --build
docker compose exec app python tools/generate_events.py tools/events_config.yaml   # данные (если пропустить, скрипт ниже создаст их сам)
docker compose exec app python batch/spark_batch_job.py                            # пакетный расчёт
docker compose exec app python -m pytest -q                                        # тесты
```

Контрольная точка целиком, с записью вывода в отчёт:

```bash
python tools/run_kt.py 1      # или 2, 3, 4, 5, all
```

Номер 5 начинается с `docker compose down -v` и стирает данные этого стека.

## Защита

```bash
# 1. чистый старт
docker compose down -v
docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic events

# 2. горячий путь: консюмер и продюсер в двух терминалах
docker compose exec app python streaming/consumer.py
docker compose exec app python streaming/producer.py

# 3. остановить консюмер (Ctrl+C), подождать 20 секунд, запустить снова; посмотреть отставание
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group student01

# 4. снимки метрик
docker compose exec mongo mongosh --quiet shop --eval "db.live_metrics.find().sort({ts:-1}).limit(3)"

# 5. холодный путь
docker compose exec app python tools/generate_events.py tools/events_config.yaml
docker compose exec app python batch/spark_batch_job.py
docker compose exec mongo mongosh --quiet shop --eval "db.revenue_by_category.find()"
```

Если Kafka ещё не готова, создание топика выдаст ошибку: подождите 15–20 секунд и повторите. Продюсер и консюмер ждут брокер сами.

## Структура

| Каталог         | Содержимое                                                   |
| --------------- | ------------------------------------------------------------ |
| `data/`         | малый набор событий; `events_full.csv` создаётся генератором |
| `docs/`         | отчёты КТ 1–5 и схема архитектуры                            |
| `hdfs-compose/` | стенд HDFS                                                   |
| `nosql/`        | шаги MongoDB и загрузка из Python                            |
| `batch/`        | пакетный расчёт в PySpark                                    |
| `streaming/`    | продюсер и консюмер                                          |
| `tools/`        | генератор, опыты с Kafka, запуск КТ                          |
| `tests/`        | тесты                                                        |
| `out/`          | результаты расчётов, в Git не хранятся                       |
