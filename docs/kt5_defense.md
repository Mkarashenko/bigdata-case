# КТ 5. Защита сквозного кейса

Схема и роли компонентов: [architecture.md](architecture.md). Команды: [README](../README.md).

## Прогон с чистого старта

<!-- run:env -->
```text
дата прогона: 2026-12-27 00:17
стенд: docker compose down -v, затем up -d

NAME                   IMAGE                STATUS
bigdata-case-app-1     case-app:1.0         Up 6 seconds
bigdata-case-kafka-1   apache/kafka:3.7.1   Up 6 seconds
bigdata-case-mongo-1   mongo:7              Up 6 seconds
bigdata-case-redis-1   redis:7              Up 6 seconds
```
<!-- /run -->

**Горячий путь: продюсер, Kafka, консюмер**

<!-- run:stream -->
```text
-- продюсер
продюсер запущен, Ctrl+C для остановки
-> {'event_time': '2026-12-26T21:17:38', 'user_id': 'u016', 'event_type': 'purchase', 'product_id': 'p206', 'category': 'books', 'price': 890}
-> {'event_time': '2026-12-26T21:17:39', 'user_id': 'u045', 'event_type': 'cart', 'product_id': 'p101', 'category': 'electronics', 'price': 34990}
-> {'event_time': '2026-12-26T21:17:40', 'user_id': 'u006', 'event_type': 'view', 'product_id': 'p100', 'category': 'electronics', 'price': 14990}
...
-> {'event_time': '2026-12-26T21:17:56', 'user_id': 'u005', 'event_type': 'view', 'product_id': 'p400', 'category': 'sports', 'price': 3290}
-> {'event_time': '2026-12-26T21:17:57', 'user_id': 'u005', 'event_type': 'cart', 'product_id': 'p205', 'category': 'books', 'price': 590}
продюсер остановлен, отправлено: 20
-- консюмер
консюмер запущен: group_id=None, auto_offset_reset=latest
первый прочитанный офсет: 0
события: {'purchase': 1} | выручка: 890 руб. | за минуту: 890 руб. | уникальных: 1
события: {'purchase': 1, 'cart': 1} | выручка: 890 руб. | за минуту: 890 руб. | уникальных: 2
...
события: {'purchase': 3, 'cart': 4, 'view': 12} | выручка: 36470 руб. | за минуту: 36470 руб. | уникальных: 16
события: {'purchase': 3, 'cart': 5, 'view': 12} | выручка: 36470 руб. | за минуту: 36470 руб. | уникальных: 16
консюмер остановлен, последний офсет: 19, обработано: 20
```
<!-- /run -->

**Снимки метрик в MongoDB**

<!-- run:live -->
```text
{"ts":"2026-12-26T21:17:57","counts":{"purchase":3,"cart":5,"view":12},"revenue":36470,"revenue_1m":36470,"unique_users":16}
{"ts":"2026-12-26T21:17:47","counts":{"purchase":2,"cart":3,"view":5},"revenue":35880,"revenue_1m":35880,"unique_users":9}
```
<!-- /run -->

**Холодный путь: Spark и витрина**

<!-- run:batch -->
```text
dropDuplicates()                     удалено 1004
dropna(user_id, event_type, price)   удалено 773
price > 0                            удалено 351
event_type из списка                 удалено 281
очистка: было 36687, стало 34278, удалено 2409

+-----------+-------+------+
|   category|revenue|orders|
+-----------+-------+------+
|electronics|6411530|   347|
|    clothes|1286990|   351|
|     sports| 720650|   265|
|      books| 576280|   692|
+-----------+-------+------+

+-----------+-----+---------+----------+
|   category|views|purchases|conversion|
+-----------+-----+---------+----------+
|      books| 6823|      692|     0.101|
|     sports| 4527|      265|     0.059|
|    clothes| 6488|      351|     0.054|
|electronics|11092|      347|     0.031|
+-----------+-----+---------+----------+

в MongoDB записано категорий: 4
{'category': 'electronics', 'revenue': 6411530, 'orders': 347}
{'category': 'clothes', 'revenue': 1286990, 'orders': 351}
{'category': 'sports', 'revenue': 720650, 'orders': 265}
{'category': 'books', 'revenue': 576280, 'orders': 692}
```
<!-- /run -->

**Тесты**

<!-- run:tests -->
```text
......                                                                   [100%]
6 passed in 12.10s
```
<!-- /run -->