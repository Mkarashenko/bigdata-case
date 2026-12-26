# КТ 1. Практика работы с HDFS

Все команды выполнены на учебном стенде из `hdfs-compose/`. Вывод ниже записан скриптом `tools/run_kt.py`.

<!-- run:env -->
```text
дата прогона: 2026-12-27 00:11
стенд: apache/hadoop:3, один NameNode и один DataNode

NAME                      IMAGE             STATUS
hdfs-compose-datanode-1   apache/hadoop:3   Up 24 seconds
hdfs-compose-namenode-1   apache/hadoop:3   Up 24 seconds
```
<!-- /run -->

## Шаг 1. Свой каталог

<!-- run:step1 -->
```text
$ hdfs dfs -mkdir -p /case/student01


$ hdfs dfs -ls /case
Found 1 items
drwxr-xr-x   - hadoop supergroup          0 2026-12-26 21:11 /case/student01
```
<!-- /run -->

В третьей колонке прочерк: у каталога нет фактора репликации, потому что это запись в метаданных NameNode, а реплицируются только блоки.

## Шаг 2. Загрузка данных

<!-- run:step2 -->
```text
$ hdfs dfs -put /tmp/events_sample.csv /case/student01/


$ hdfs dfs -ls /case/student01
Found 1 items
-rw-r--r--   1 hadoop supergroup        459 2026-12-26 21:12 /case/student01/events_sample.csv

$ hdfs dfs -du -h /case/student01
459  459  /case/student01/events_sample.csv
```
<!-- /run -->

Команда `-du -h` печатает размер файла и место с учётом всех копий. Числа совпадают, потому что копия одна. При трёх копиях второе число было бы втрое больше.

## Шаг 3. Чтение

<!-- run:step3 -->
```text
$ hdfs dfs -cat /case/student01/events_sample.csv | head -5
event_time,user_id,event_type,product_id,category,price
2026-02-02 10:00:01,u001,view,p100,electronics,14990
2026-02-02 10:00:07,u002,view,p205,books,590
2026-02-02 10:00:15,u001,cart,p100,electronics,14990
2026-02-02 10:01:02,u003,view,p310,clothes,2490

$ hdfs dfs -get /case/student01/events_sample.csv /tmp/copy.csv


$ head -3 /tmp/copy.csv
event_time,user_id,event_type,product_id,category,price
2026-02-02 10:00:01,u001,view,p100,electronics,14990
2026-02-02 10:00:07,u002,view,p205,books,590

$ diff /tmp/events_sample.csv /tmp/copy.csv && echo "файлы идентичны"
файлы идентичны
```
<!-- /run -->

`diff` не нашёл различий: файл прошёл путь «диск, HDFS, диск» без искажений.

## Шаг 4. Блоки и репликация

<!-- run:step4 -->
```text
$ hdfs fsck /case/student01/events_sample.csv -files -blocks -locations
Connecting to namenode via http://namenode:9870/fsck?ugi=hadoop&files=1&blocks=1&locations=1&path=%2Fcase%2Fstudent01%2Fevents_sample.csv
FSCK started by hadoop (auth:SIMPLE) from /172.19.0.2 for path /case/student01/events_sample.csv at Sat Dec 26 21:12:16 UTC 2026

/case/student01/events_sample.csv 459 bytes, replicated: replication=1, 1 block(s):  OK
0. BP-942551785-172.19.0.2-1798319497064:blk_1073741825_1001 len=459 Live_repl=1  [DatanodeInfoWithStorage[172.19.0.3:9866,DS-c0d4a577-a650-4c16-8dba-8a45383650a7,DISK]]


Status: HEALTHY
 Number of data-nodes:	1
 Number of racks:		1
 Total dirs:			0
 Total symlinks:		0

Replicated Blocks:
 Total size:	459 B
 Total files:	1
 Total blocks (validated):	1 (avg. block size 459 B)
 Minimally replicated blocks:	1 (100.0 %)
 Over-replicated blocks:	0 (0.0 %)
 Under-replicated blocks:	0 (0.0 %)
 Mis-replicated blocks:		0 (0.0 %)
 Default replication factor:	1
 Average block replication:	1.0
 Missing blocks:		0
 Corrupt blocks:		0
 Missing replicas:		0 (0.0 %)
 Blocks queued for replication:	0

Erasure Coded Block Groups:
 Total size:	0 B
 Total files:	0
 Total block groups (validated):	0
 Minimally erasure-coded block groups:	0
 Over-erasure-coded block groups:	0
 Under-erasure-coded block groups:	0
 Unsatisfactory placement block groups:	0
 Average block group size:	0.0
 Missing block groups:		0
 Corrupt block groups:		0
 Missing internal blocks:	0
 Blocks queued for replication:	0
FSCK ended at Sat Dec 26 21:12:16 UTC 2026 in 9 milliseconds


The filesystem under path '/case/student01/events_sample.csv' is HEALTHY
```
<!-- /run -->

| Что искали | Где в выводе | Что означает |
|---|---|---|
| Число блоков | `1 block(s)` | Файл занимает 459 байт, это меньше блока в 128 МБ, поэтому блок один. До 128 МБ он не дополняется |
| Заданная репликация | `replication=1` | Столько копий мы заказали |
| Фактическая репликация | `Live_repl=1` | Столько копий реально есть |
| Адрес узла | `DatanodeInfoWithStorage[...]` | DataNode, на котором лежит копия. Он же виден на вкладке Datanodes в веб-интерфейсе |
| Вердикт | `Status: HEALTHY` | Все блоки на месте |

Репликация равна 1, а не 3, потому что так задано в `hdfs-compose/config` строкой `HDFS-SITE.XML_dfs.replication=1`. Узел с данными один, и вторую копию положить некуда.

## Шаг 5. Две копии на одном узле

<!-- run:step5 -->
```text
$ hdfs dfs -setrep 2 /case/student01/events_sample.csv
Replication 2 set: /case/student01/events_sample.csv

$ hdfs fsck /case/student01/events_sample.csv -files -blocks
Connecting to namenode via http://namenode:9870/fsck?ugi=hadoop&files=1&blocks=1&path=%2Fcase%2Fstudent01%2Fevents_sample.csv
FSCK started by hadoop (auth:SIMPLE) from /172.19.0.2 for path /case/student01/events_sample.csv at Sat Dec 26 21:12:21 UTC 2026

/case/student01/events_sample.csv 459 bytes, replicated: replication=2, 1 block(s):  Under replicated BP-942551785-172.19.0.2-1798319497064:blk_1073741825_1001. Target Replicas is 2 but found 1 live replica(s), 0 decommissioned replica(s), 0 decommissioning replica(s).
0. BP-942551785-172.19.0.2-1798319497064:blk_1073741825_1001 len=459 Live_repl=1


Status: HEALTHY
 Number of data-nodes:	1
 Number of racks:		1
 Total dirs:			0
 Total symlinks:		0

Replicated Blocks:
 Total size:	459 B
 Total files:	1
 Total blocks (validated):	1 (avg. block size 459 B)
 Minimally replicated blocks:	1 (100.0 %)
 Over-replicated blocks:	0 (0.0 %)
 Under-replicated blocks:	1 (100.0 %)
 Mis-replicated blocks:		0 (0.0 %)
 Default replication factor:	1
 Average block replication:	1.0
 Missing blocks:		0
 Corrupt blocks:		0
 Missing replicas:		1 (50.0 %)
 Blocks queued for replication:	0

Erasure Coded Block Groups:
 Total size:	0 B
 Total files:	0
 Total block groups (validated):	0
 Minimally erasure-coded block groups:	0
 Over-erasure-coded block groups:	0
 Under-erasure-coded block groups:	0
 Unsatisfactory placement block groups:	0
 Average block group size:	0.0
 Missing block groups:		0
 Corrupt block groups:		0
 Missing internal blocks:	0
 Blocks queued for replication:	0
FSCK ended at Sat Dec 26 21:12:21 UTC 2026 in 1 milliseconds


The filesystem under path '/case/student01/events_sample.csv' is HEALTHY

$ hdfs dfs -cat /case/student01/events_sample.csv | head -2
event_time,user_id,event_type,product_id,category,price
2026-02-02 10:00:01,u001,view,p100,electronics,14990

$ hdfs dfs -setrep 1 /case/student01/events_sample.csv
Replication 1 set: /case/student01/events_sample.csv

$ hdfs fsck /case/student01/events_sample.csv
Connecting to namenode via http://namenode:9870/fsck?ugi=hadoop&path=%2Fcase%2Fstudent01%2Fevents_sample.csv
FSCK started by hadoop (auth:SIMPLE) from /172.19.0.2 for path /case/student01/events_sample.csv at Sat Dec 26 21:12:28 UTC 2026


Status: HEALTHY
 Number of data-nodes:	1
 Number of racks:		1
 Total dirs:			0
 Total symlinks:		0

Replicated Blocks:
 Total size:	459 B
 Total files:	1
 Total blocks (validated):	1 (avg. block size 459 B)
 Minimally replicated blocks:	1 (100.0 %)
 Over-replicated blocks:	0 (0.0 %)
 Under-replicated blocks:	0 (0.0 %)
 Mis-replicated blocks:		0 (0.0 %)
 Default replication factor:	1
 Average block replication:	1.0
 Missing blocks:		0
 Corrupt blocks:		0
 Missing replicas:		0 (0.0 %)
 Blocks queued for replication:	0

Erasure Coded Block Groups:
 Total size:	0 B
 Total files:	0
 Total block groups (validated):	0
 Minimally erasure-coded block groups:	0
 Over-erasure-coded block groups:	0
 Under-erasure-coded block groups:	0
 Unsatisfactory placement block groups:	0
 Average block group size:	0.0
 Missing block groups:		0
 Corrupt block groups:		0
 Missing internal blocks:	0
 Blocks queued for replication:	0
FSCK ended at Sat Dec 26 21:12:28 UTC 2026 in 2 milliseconds


The filesystem under path '/case/student01/events_sample.csv' is HEALTHY
```
<!-- /run -->

После `-setrep 2` изменилось только желаемое число копий в метаданных. Второго DataNode нет, поэтому блок помечен как недореплицированный. Файл при этом читается, что видно по выводу `-cat`: единственная копия жива. После возврата к `-setrep 1` предупреждение исчезло.

## Шаг 6. Веб-интерфейс

![Карточка файла в веб-интерфейсе NameNode](img/kt1_web.png)

Block ID на карточке файла совпадает с `blk_...` из вывода `fsck`: это один и тот же блок, показанный двумя инструментами.

## Шаг 7. Корзина и статистика

<!-- run:step7 -->
```text
$ hdfs dfs -put /tmp/events_sample.csv /case/student01/tmp.csv


$ hdfs dfs -rm /case/student01/tmp.csv
2026-12-26 21:12:33 INFO  TrashPolicyDefault:188 - Moved: 'hdfs://namenode/case/student01/tmp.csv' to trash at: hdfs://namenode/user/hadoop/.Trash/Current/case/student01/tmp.csv

$ hdfs dfs -ls /user/$(whoami)/.Trash/Current/case/student01/
Found 1 items
-rw-r--r--   1 hadoop supergroup        459 2026-12-26 21:12 /user/hadoop/.Trash/Current/case/student01/tmp.csv

$ hdfs dfs -count -h /case/student01
1            1                459 /case/student01

$ hdfs dfsadmin -report | head -20
Configured Capacity: 1081101176832 (1006.85 GB)
Present Capacity: 1017918911404 (948.01 GB)
DFS Remaining: 1017918885888 (948.01 GB)
DFS Used: 25516 (24.92 KB)
DFS Used%: 0.00%
Replicated Blocks:
	Under replicated blocks: 0
	Blocks with corrupt replicas: 0
	Missing blocks: 0
	Missing blocks (with replication factor 1): 0
	Low redundancy blocks with highest priority to recover: 0
	Pending deletion blocks: 0
Erasure Coded Block Groups: 
	Low redundancy block groups: 0
	Block groups with corrupt internal blocks: 0
	Missing block groups: 0
	Low redundancy blocks with highest priority to recover: 0
	Pending deletion blocks: 0

-------------------------------------------------
```
<!-- /run -->

**Корзина.** Файл не стёрся, а переехал в `.Trash`. На больших объёмах это важно: вернуть терабайт из корзины можно переименованием за секунды, а восстановление из резервной копии займёт часы. По умолчанию корзина в Hadoop выключена (`fs.trash.interval=0`), поэтому я добавил в `config` строку `CORE-SITE.XML_fs.trash.interval=1440`: удалённое хранится сутки.

**Статистика.** `-count` показывает число каталогов, файлов и объём. В `dfsadmin -report` для администратора важнее всего `Live datanodes` (сколько узлов живо) и `DFS Remaining` (сколько места осталось): по второму числу решают, когда докупать диски. На моём стенде свободно 948,01 ГБ, живой узел один (в `fsck` это строка `Number of data-nodes: 1`).

## Ответы на вопросы

**Зачем HDFS делит файлы на блоки и почему 128 МБ, а не 4 КБ?**
Куски одного файла лежат на разных узлах, поэтому их можно читать и обрабатывать параллельно, а потерянный кусок легко восстановить отдельно от остальных. Размер выбран крупным из-за NameNode: он держит сведения о каждом блоке в оперативной памяти. Терабайт данных это около 8 тысяч блоков по 128 МБ или почти 270 миллионов по 4 КБ. Кроме того, длинное последовательное чтение для диска быстрее, чем множество коротких.

**Что означает «under-replicated» и когда статус исчезнет сам?**
Живых копий блока меньше, чем заказано, но хотя бы одна есть, и данные доступны. Статус уйдёт сам, когда в кластере появится ещё один DataNode: NameNode увидит его и прикажет скопировать туда блок. Потеря данных выглядит иначе, в `fsck` это `Missing blocks` или `Corrupt blocks`.

**Как разделён труд между NameNode и DataNode и почему чтение не идёт через NameNode?**
NameNode знает дерево каталогов, состав файлов и расположение копий, а сами байты хранят DataNode. Клиент спрашивает у NameNode адреса блоков и дальше качает данные прямо с узлов. Если бы весь трафик шёл через NameNode, скорость кластера упёрлась бы в сеть одной машины, и новые узлы её бы не повышали.

**Для каких данных магазина HDFS подходит, а для каких нет?**
Подходит для архива всех событий за несколько лет: он большой, пишется один раз и читается целиком при расчётах. Не подходит для корзины покупателя: это маленькая запись, которая постоянно меняется и нужна за миллисекунды. HDFS не умеет править середину файла, а миллионы мелких файлов забьют память NameNode.

## Вывод

Распределённое хранение держится на двух приёмах. Деление на блоки даёт параллельность, а репликация позволяет терять узлы без потери данных. На шаге 5 видно, что система сравнивает желаемое число копий с фактическим и сама ждёт возможности устранить разницу.
