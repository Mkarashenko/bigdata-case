"""Запускает контрольную точку на Docker-стенде и вписывает реальный вывод в отчёт.

Нужны Docker и Python 3.10+ (сторонние пакеты на хосте не нужны):
    python tools/run_kt.py 1        # или 2, 3, 4, 5
    python tools/run_kt.py all

STUDENT_ID задаёт имя каталога в HDFS и группы Kafka (по умолчанию student01).
"""
import os
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ME = os.getenv("STUDENT_ID", "student01")
DC = ["docker", "compose"]
HDFS = DC + ["-f", "hdfs-compose/docker-compose.yml"]
BIN = "/opt/kafka/bin"
BROKER = "--bootstrap-server localhost:9092"


def sh(cmd, check=True, quiet=False, timeout=1800):
    """Запускает команду и возвращает stdout вместе со stderr."""
    print("$", " ".join(cmd), flush=True)
    r = subprocess.run(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                       encoding="utf-8", errors="replace", timeout=timeout)
    out = r.stdout.strip()
    if not quiet:
        print(out, flush=True)
    if check and r.returncode:
        sys.exit(f"команда завершилась с кодом {r.returncode}\n{out}")
    return out


def fill(doc, key, text):
    """Заменяет в отчёте содержимое блока <!-- run:key --> ... <!-- /run -->."""
    path = ROOT / "docs" / doc
    body = path.read_text(encoding="utf-8")
    pattern = re.compile(rf"(<!-- run:{re.escape(key)} -->\n).*?(<!-- /run -->)", re.S)
    if not pattern.search(body):
        raise SystemExit(f"в {doc} нет блока {key}")
    block = f"```text\n{text.strip()}\n```\n"
    body = pattern.sub(lambda m: m.group(1) + block + m.group(2), body)
    path.write_text(body, encoding="utf-8", newline="\n")


def sections(text):
    """Делит вывод скрипта по строкам-меткам «#@ ключ»."""
    parts = re.split(r"^#@ (\w+)\s*$", text, flags=re.M)
    return {k: v.strip("\n") for k, v in zip(parts[1::2], parts[2::2])}


def stamp(stand):
    return f"дата прогона: {datetime.now():%Y-%m-%d %H:%M}\nстенд: {stand}"


def wait(cmd, ready, tries=40, pause=5):
    for _ in range(tries):
        if ready(sh(cmd, check=False, quiet=True)):
            return
        time.sleep(pause)
    sys.exit("сервис не поднялся: " + " ".join(cmd))


def app(*cmd, **kw):
    return sh(DC + ["exec", "-T", "app", *cmd], **kw)


def kafka(cmd, **kw):
    return sh(DC + ["exec", "-T", "kafka", "bash", "-c", f"{BIN}/{cmd}"], **kw)


def stack_up(*services):
    sh(DC + ["up", "-d", *services], quiet=True)
    if not services or "mongo" in services:
        wait(DC + ["exec", "-T", "mongo", "mongosh", "--quiet", "--eval", "db.runCommand({ping:1}).ok"],
             lambda o: o.strip().endswith("1"))
    if not services or "kafka" in services:
        wait(DC + ["exec", "-T", "kafka", "bash", "-c", f"{BIN}/kafka-topics.sh {BROKER} --list && echo READY"],
             lambda o: "READY" in o)


def kt1():
    doc, folder = "kt1_hdfs.md", f"/case/{ME}"
    f = f"{folder}/events_sample.csv"

    def nn(cmd, **kw):
        return sh(HDFS + ["exec", "-T", "namenode", "bash", "-c", cmd + " 2>&1"], **kw)

    sh(HDFS + ["up", "-d"], quiet=True)
    wait(HDFS + ["exec", "-T", "namenode", "bash", "-c", "hdfs dfsadmin -report 2>&1"],
         lambda o: "Live datanodes (1)" in o)
    nn("hdfs dfsadmin -safemode wait", quiet=True)
    nn(f"hdfs dfs -rm -r -f -skipTrash {folder}; rm -f /tmp/copy.csv", quiet=True)

    def steps(key, cmds):
        fill(doc, key, "\n\n".join(f"$ {c}\n{nn(c, check=False)}" for c in cmds))

    fill(doc, "env", stamp("apache/hadoop:3, один NameNode и один DataNode") + "\n\n"
         + sh(HDFS + ["ps", "--format", "table {{.Name}}\t{{.Image}}\t{{.Status}}"]))
    steps("step1", [f"hdfs dfs -mkdir -p {folder}", "hdfs dfs -ls /case"])
    sh(HDFS + ["cp", "data/events_sample.csv", "namenode:/tmp/events_sample.csv"], quiet=True)
    steps("step2", [f"hdfs dfs -put /tmp/events_sample.csv {folder}/",
                    f"hdfs dfs -ls {folder}", f"hdfs dfs -du -h {folder}"])
    steps("step3", [f"hdfs dfs -cat {f} | head -5", f"hdfs dfs -get {f} /tmp/copy.csv",
                    "head -3 /tmp/copy.csv",
                    'diff /tmp/events_sample.csv /tmp/copy.csv && echo "файлы идентичны"'])
    steps("step4", [f"hdfs fsck {f} -files -blocks -locations"])
    steps("step5", [f"hdfs dfs -setrep 2 {f}", f"hdfs fsck {f} -files -blocks",
                    f"hdfs dfs -cat {f} | head -2",
                    f"hdfs dfs -setrep 1 {f}", f"hdfs fsck {f}"])
    steps("step7", [f"hdfs dfs -put /tmp/events_sample.csv {folder}/tmp.csv",
                    f"hdfs dfs -rm {folder}/tmp.csv",
                    f"hdfs dfs -ls /user/$(whoami)/.Trash/Current{folder}/",
                    f"hdfs dfs -count -h {folder}", "hdfs dfsadmin -report | head -20"])
    print(f"\nШаг 6 руками: http://localhost:9870 -> Utilities -> Browse the file system "
          f"-> {f}, скриншот сохранить как docs/img/kt1_web.png")


def kt2():
    doc = "kt2_nosql.md"
    stack_up("mongo", "redis", "kafka", "app")
    ver = sh(DC + ["exec", "-T", "mongo", "mongosh", "--quiet", "--eval", "db.version()"])
    fill(doc, "env", stamp(f"MongoDB {ver}, Redis из образа redis:7 (docker compose)"))
    out = sections(sh(DC + ["exec", "-T", "mongo", "mongosh", "--quiet", "shop", "/nosql/kt2_steps.js"]))
    for key, text in out.items():
        fill(doc, key, text)
    fill(doc, "python", app("python", "nosql/load_and_query.py"))

    def redis(*args):
        return sh(DC + ["exec", "-T", "redis", "redis-cli", *args])

    redis("DEL", "views:p100", "views:p205", "online:2026-02-02", "cart:u001", "top:views")
    lines = []
    for args in (["INCR", "views:p100"], ["INCR", "views:p100"], ["INCR", "views:p205"],
                 ["GET", "views:p100"],
                 ["SADD", "online:2026-02-02", "u001"], ["SADD", "online:2026-02-02", "u002"],
                 ["SADD", "online:2026-02-02", "u001"], ["SCARD", "online:2026-02-02"],
                 ["SET", "cart:u001", '{"p100":1}'], ["EXPIRE", "cart:u001", "3600"],
                 ["TTL", "cart:u001"]):
        lines.append(f"> {' '.join(args)}\n{redis(*args)}")
    fill(doc, "redis", "\n".join(lines))


def kt3():
    doc = "kt3_spark.md"
    stack_up("mongo", "kafka", "app")
    fill(doc, "env", stamp("контейнер app: Python 3.11, Java 17, PySpark 3.5.1"))
    fill(doc, "generator", app("python", "tools/generate_events.py", "tools/events_config.yaml"))
    for key, text in sections(batch()).items():
        fill(doc, key, text)


def batch():
    # логи Spark уходят в stderr, в отчёт они не нужны
    return app("bash", "-c", "python batch/spark_batch_job.py 2>out/spark.log || (tail -30 out/spark.log; exit 1)")


def new_topic():
    kafka(f"kafka-topics.sh {BROKER} --delete --if-exists --topic events", check=False)
    time.sleep(3)
    for group in (ME, ME + "-v2"):          # забываем закладки прошлых прогонов
        kafka(f"kafka-consumer-groups.sh {BROKER} --delete --group {group}", check=False, quiet=True)
    return kafka(f"kafka-topics.sh {BROKER} --create --topic events && {BIN}/kafka-topics.sh {BROKER} --list")


def lag():
    return kafka(f"kafka-consumer-groups.sh {BROKER} --describe --group {ME}")


def kt4():
    doc = "kt4_kafka.md"
    env = ["exec", "-T", "-e", f"STUDENT_ID={ME}", "app", "python", "tools/kt4_experiment.py"]

    def phase(name):
        return sh(DC + env + [name])

    stack_up("mongo", "kafka", "app")
    fill(doc, "env", stamp("apache/kafka:3.7.1, один брокер, топик events с одной партицией"))
    fill(doc, "topic", new_topic())
    fill(doc, "stream", phase("stream"))
    fill(doc, "console", kafka(f"kafka-console-consumer.sh {BROKER} --topic events "
                               "--from-beginning --max-messages 5"))
    fill(doc, "a", phase("a"))
    new_topic()
    fill(doc, "b1", phase("b1"))
    fill(doc, "lag1", lag())
    fill(doc, "b2", phase("b2"))
    fill(doc, "lag2", lag())
    fill(doc, "c", phase("c"))
    fill(doc, "mongo", live_metrics())


def live_metrics():
    js = ("db.live_metrics.find({}, {_id: 0}).sort({ts: -1}).limit(3)"
          ".forEach(d => print(EJSON.stringify(d)))")
    return sh(DC + ["exec", "-T", "mongo", "mongosh", "--quiet", "shop", "--eval", js])


def kt5():
    """Чистый старт обоих путей. Стирает тома стека, данные создаются заново."""
    doc = "kt5_defense.md"
    sh(DC + ["down", "-v"], quiet=True)
    stack_up()
    fill(doc, "env", stamp("docker compose down -v, затем up -d") + "\n\n"
         + sh(DC + ["ps", "--format", "table {{.Name}}\t{{.Image}}\t{{.Status}}"]))
    new_topic()
    fill(doc, "stream", app("python", "tools/kt4_experiment.py", "stream"))
    fill(doc, "live", live_metrics())
    app("python", "tools/generate_events.py", "tools/events_config.yaml")
    out = sections(batch())
    fill(doc, "batch", "\n\n".join(out[k] for k in ("cleaning", "q2", "q4", "mongo")))
    fill(doc, "tests", app("python", "-m", "pytest", "-q"))


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    jobs = {"1": kt1, "2": kt2, "3": kt3, "4": kt4, "5": kt5}
    arg = sys.argv[1] if len(sys.argv) > 1 else ""
    if arg == "all":
        for job in jobs.values():
            job()
    elif arg in jobs:
        jobs[arg]()
    else:
        sys.exit(__doc__)
    print("\nготово, вывод вписан в docs/")
