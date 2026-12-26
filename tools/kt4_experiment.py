"""КТ 4: запуск потока и опыты А, Б, В с перезапуском консюмера.

Выполняется внутри контейнера app; вызывает его tools/run_kt.py.
    python tools/kt4_experiment.py stream|a|b1|b2|c
"""
import os
import signal
import subprocess
import sys
import time

WORK = int(os.getenv("WORK_SEC", "20"))     # сколько работает консюмер
IDLE = int(os.getenv("IDLE_SEC", "30"))     # сколько длится простой
GROUP = os.getenv("STUDENT_ID", "student01")
LOGS = "out/kt4"


def start(name, *args):
    os.makedirs(LOGS, exist_ok=True)
    log = open(f"{LOGS}/{name}.log", "w", encoding="utf-8")
    proc = subprocess.Popen([sys.executable, "-u", *args], stdout=log,
                            stderr=subprocess.STDOUT)
    return proc, log.name


def stop(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGINT)
    try:
        proc.wait(30)
    except subprocess.TimeoutExpired:
        proc.kill()


def report(title, path, head=3, tail=2):
    with open(path, encoding="utf-8") as f:
        lines = f.read().splitlines()
    print(f"-- {title}")
    if len(lines) > head + tail:
        lines = lines[:head] + ["..."] + lines[-tail:]
    print("\n".join(lines), flush=True)


def consumer(name, *args):
    return start(name, "streaming/consumer.py", *args)


def producer(name):
    return start(name, "streaming/producer.py")


def two_runs(tag, *args, head=3):
    """Консюмер работает, падает на IDLE секунд и стартует снова; продюсер не ждёт."""
    prod, _ = producer(f"{tag}_producer")
    first, log1 = consumer(f"{tag}_run1", *args)
    time.sleep(WORK)
    stop(first)
    time.sleep(IDLE)
    second, log2 = consumer(f"{tag}_run2", *args)
    time.sleep(WORK)
    stop(second)
    stop(prod)
    report("первый запуск", log1, head)
    print(f"-- простой {IDLE} с, продюсер продолжал слать события")
    report("второй запуск", log2, head)


def main(phase):
    if phase == "stream":
        cons, clog = consumer("stream_consumer", "--group", "none", "--reset", "latest")
        time.sleep(5)
        prod, plog = producer("stream_producer")
        time.sleep(WORK)
        stop(prod)
        time.sleep(2)
        stop(cons)
        report("продюсер", plog, 4, 3)
        report("консюмер", clog, 4, 3)
    elif phase == "a":
        two_runs("a", "--group", "none", "--reset", "latest", "--no-mongo")
    elif phase == "b1":                       # первый запуск и накопление LAG
        prod, _ = producer("b_producer")
        cons, log = consumer("b_run1", "--group", GROUP, "--no-mongo")
        time.sleep(WORK)
        stop(cons)
        time.sleep(IDLE)
        stop(prod)
        report("первый запуск", log)
        print(f"-- простой {IDLE} с, продюсер продолжал слать события")
    elif phase == "b2":                       # второй запуск той же группы
        cons, log = consumer("b_run2", "--group", GROUP, "--no-mongo")
        time.sleep(WORK)
        stop(cons)
        report("второй запуск", log)
    elif phase == "c":
        cons, log = consumer("c_run1", "--group", GROUP + "-v2", "--no-mongo")
        time.sleep(WORK)
        stop(cons)
        report(f"группа {GROUP}-v2", log)
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")
