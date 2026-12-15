"""Run the streaming lab and record the interruption, lag and Iceberg checks."""

import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import time
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from urllib.request import urlopen

from pipeline import (
    ANSWERS, BACKEND_PORT, DECISIONS, DEFAULT_LAKE, MODEL, PAUSE_SECONDS, ROOT, SINK, VACANCIES,
    catalog, export_answers, now, select_vacancies,
)

HERE = Path(__file__).resolve().parent
ADMIN = "kafka:9092"


def kafka(compose, tool, *args, timeout=30):
    return subprocess.run(
        [*compose, "exec", "-T", "kafka", f"/opt/kafka/bin/kafka-{tool}.sh", "--bootstrap-server", ADMIN, *args],
        cwd=ROOT,
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout,
    )


def check(result):
    result.check_returncode()
    return result.stdout.strip()


def wait_until(predicate, timeout, interval=1):
    stop = time.monotonic() + timeout
    while time.monotonic() < stop:
        if value := predicate():
            return value
        time.sleep(interval)
    raise TimeoutError(f"Timed out after {timeout} seconds")


def events(path, kind):
    result = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("event") == kind:
            result.append(row)
    return result


def describe(compose, group, topic, log_file):
    result = kafka(compose, "consumer-groups", "--describe", "--group", group)
    with log_file.open("a", encoding="utf-8") as stream:
        stream.write(f"\n{now()} {group}\n{result.stdout}{result.stderr}")
    if result.returncode:
        raise RuntimeError(f"Unable to read Kafka offsets for {group}: {result.stderr.strip() or result.stdout.strip()}")
    for line in result.stdout.splitlines():
        cols = line.split()
        if len(cols) > 5 and cols[0:3] == [group, topic, "0"]:
            return tuple(int(value) if value.isdigit() else None for value in (cols[3], cols[5]))
    return None, None


def stop_process(process):
    if process.poll() is None:
        process.kill()
    process.wait(timeout=15)


def backend_ready():
    try:
        with urlopen(f"http://127.0.0.1:{BACKEND_PORT}/health", timeout=1) as response:
            return json.load(response)["model"] == MODEL
    except OSError:
        return False


def run(args):
    docker = ["wsl.exe", "--exec", "docker"] if args.docker_in_wsl else ["docker"]
    if not shutil.which(docker[0]):
        raise SystemExit(f"Cannot find {docker[0]} on PATH")
    if args.pause < 120:
        raise SystemExit("The interruption test requires a pause of at least 120 seconds.")
    info = subprocess.run([*docker, "info", "--format", "{{.ServerVersion}}"],
                          cwd=ROOT, timeout=20)
    if info.returncode:
        raise SystemExit("Docker is unavailable. Check that the selected Docker engine is running.")
    compose = [*docker, "compose", "-f", "streaming/compose.yaml"]
    from confluent_kafka import Consumer, TopicPartition

    evidence = args.evidence.resolve()
    if not args.resume and evidence.exists() and any(evidence.iterdir()):
        raise ValueError(f"Choose an empty evidence directory: {evidence}")
    table_catalog = catalog(args.lake)
    try:
        exists = table_catalog.table_exists(args.table)
    finally:
        table_catalog.engine.dispose()
    if exists and not args.resume:
        raise ValueError(f"Choose an unused Iceberg table name: {args.table}")
    if args.resume and not exists:
        raise ValueError(f"The Iceberg table for this run is missing: {args.table}")
    batch = ROOT / "data" / "streaming-batch.json"
    selected = json.loads(batch.read_text(encoding="utf-8")) if args.resume else select_vacancies(args.lake, args.limit)
    if len({row["vacancy_id"] for row in selected}) != len(selected):
        raise ValueError("Selected vacancies must have distinct IDs")
    logs = evidence / "consumer-groups.log"
    if args.resume:
        if (evidence / "decision-after.log").exists():
            raise ValueError("This recovery requires an interruption before the decision service was restarted")
        samples = json.loads((evidence / "metrics.json").read_text(encoding="utf-8"))
        stopped = next((point for point in reversed(samples) if point["phase"] == "stopped"), None)
        if not stopped or not 0 < (stopped["decision_offset"] or 0) < len(selected):
            raise ValueError("No valid recorded interruption offset")
        sent = events(evidence / "producer.log", "sent")
        if [row["vacancy_id"] for row in sent] != [row["vacancy_id"] for row in selected]:
            raise ValueError("The saved batch and producer log differ")
    else:
        samples = []
        evidence.mkdir(parents=True, exist_ok=True)
        batch.write_text(json.dumps(selected, ensure_ascii=False), encoding="utf-8")
        with (evidence / "selection.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=["vacancy_id", "published_at"], extrasaction="ignore")
            writer.writeheader()
            writer.writerows(selected)
    subprocess.run([*compose, "up", "-d"], cwd=ROOT, check=True, timeout=300)
    wait_until(lambda: kafka(compose, "topics", "--list").returncode == 0, timeout=90)
    if not args.resume:
        with (evidence / "topics.log").open("w", encoding="utf-8") as stream:
            for topic in (VACANCIES, ANSWERS):
                check(kafka(compose, "topics", "--create", "--if-not-exists", "--topic", topic,
                            "--partitions", "1", "--replication-factor", "1"))
                stream.write(check(kafka(compose, "topics", "--describe", "--topic", topic)) + "\n")
    probe = Consumer({"bootstrap.servers": args.broker, "group.id": "hw7-preflight"})
    try:
        if args.resume:
            bounds = probe.get_watermark_offsets(TopicPartition(VACANCIES, 0), timeout=10)
            if bounds != (0, len(selected)):
                raise ValueError(f"The existing Kafka volume does not contain the original batch: {bounds}")
            offset, _ = describe(compose, DECISIONS, VACANCIES, logs)
            if offset != stopped["decision_offset"]:
                raise ValueError(f"Recovered broker offset {offset} differs from the recorded interruption")
        else:
            for topic in (VACANCIES, ANSWERS):
                if probe.get_watermark_offsets(TopicPartition(topic, 0), timeout=10) != (0, 0):
                    raise ValueError(f"Expected a fresh broker volume with an empty {topic} topic")
    finally:
        probe.close()

    with ExitStack() as stack:
        def start(role, filename):
            logfile = stack.enter_context((evidence / filename).open("ab" if args.resume else "wb"))
            process = subprocess.Popen(
                [sys.executable, "-u", str(HERE / "pipeline.py"), role, "--lake", str(args.lake),
                 "--batch", str(batch), "--broker", args.broker, "--table", args.table],
                stdout=logfile, stderr=subprocess.STDOUT, env={**os.environ, "PYTHONUTF8": "1"},
            )
            stack.callback(stop_process, process)
            return process

        def snapshot(phase):
            decision_offset, kafka_lag = describe(compose, DECISIONS, VACANCIES, logs)
            answer_offset, sink_lag = describe(compose, SINK, ANSWERS, logs)
            sink_events = events(evidence / "sink.log", "committed")
            saved_ids = {row["vacancy_id"] for row in sink_events}
            point = {"at": now(), "phase": phase, "decision_offset": decision_offset,
                     "decision_lag": kafka_lag, "sink_offset": answer_offset, "sink_lag": sink_lag,
                     "saved_unique": len(saved_ids), "end_to_end_remaining": len(selected) - len(saved_ids)}
            samples.append(point)
            (evidence / "metrics.json").write_text(json.dumps(samples, indent=2), encoding="utf-8")
            return point

        def ensure_alive(*processes):
            for process in processes:
                if process.poll() is not None:
                    raise RuntimeError(f"Process {process.args[3]} exited: {process.returncode}; see {evidence}")

        backend = start("backend", "backend.log")
        wait_until(backend_ready, 15)
        sink_process = start("sink", "sink.log")
        if args.resume:
            stopped_at = stopped["at"]
        else:
            producer = start("producer", "producer.log")
            if producer.wait(timeout=90):
                raise RuntimeError("Producer failed; see producer.log")
            sent = events(evidence / "producer.log", "sent")
            if [row["vacancy_id"] for row in sent] != [row["vacancy_id"] for row in selected]:
                raise RuntimeError("Sent Kafka messages differ from the selected batch")
            before = start("decision", "decision-before.log")
            cut = len(selected) // 2
            next_sample = 0.0
            deadline = time.monotonic() + 180
            while len(events(evidence / "decision-before.log", "committed")) < cut:
                ensure_alive(backend, sink_process, before)
                if time.monotonic() > deadline:
                    raise TimeoutError("Initial decision service did not reach the interruption threshold")
                if time.monotonic() >= next_sample and events(evidence / "decision-before.log", "committed"):
                    snapshot("running")
                    next_sample = time.monotonic() + 10
                time.sleep(0.25)
            stop_process(before)
            stopped_at = now()
            stopped = snapshot("stopped")
            time.sleep(args.pause)
        offset = stopped["decision_offset"]
        if offset is None or not 0 < offset < len(selected):
            raise RuntimeError(f"Unexpected offset after killing: {offset}")
        paused = snapshot("before_restart")
        if paused["decision_offset"] is None:
            raise RuntimeError("Kafka did not report a committed offset before restart")
        if paused["decision_offset"] != offset:
            raise RuntimeError("Decision offset advanced while the service was stopped")
        restarted_at = now()
        after = start("decision", "decision-after.log")
        deadline = time.monotonic() + 600
        while len({row["vacancy_id"] for row in events(evidence / "sink.log", "committed")}) < len(selected):
            ensure_alive(backend, sink_process, after)
            if time.monotonic() > deadline:
                raise TimeoutError("The pipeline failed to save all vacancies before its deadline")
            snapshot("resumed")
            time.sleep(5)

        def drained():
            point = snapshot("draining")
            return point if point["decision_lag"] == point["sink_lag"] == 0 else None

        final = wait_until(drained, timeout=60, interval=2)
        before_events = events(evidence / "decision-before.log", "committed")
        # The final offset commit can become visible just before its log line.
        def completed_log():
            rows = events(evidence / "decision-after.log", "committed")
            return rows if rows and rows[-1]["offset"] == len(selected) - 1 else None

        after_events = wait_until(completed_log, timeout=10)
        if not after_events or after_events[0]["offset"] != offset:
            raise RuntimeError("Restart did not resume at the Kafka group's committed offset")
        if [row["offset"] for row in after_events] != list(range(offset, len(selected))):
            raise RuntimeError("Offsets after restart are not consecutive")
        integrity = export_answers(args.lake, args.table, batch, evidence / "answers.csv")
        if len(before_events) not in (offset, offset - 1):
            raise RuntimeError("Unexpected discrepancy between committed offsets and the pre-kill log")
        pause_elapsed = (datetime.fromisoformat(restarted_at) - datetime.fromisoformat(stopped_at)).total_seconds()
        wall_seconds = (datetime.fromisoformat(after_events[-1]["at"]) -
                        datetime.fromisoformat(before_events[0]["at"])).total_seconds()
        throughput = round(60 * (len(selected) - 1) / (wall_seconds - pause_elapsed), 2)
        summary = {**integrity, "model": MODEL, "delay_seconds": PAUSE_SECONDS,
                   "pause_seconds": round(pause_elapsed, 2), "vacancies_per_active_minute": throughput,
                   "stopped_offset": offset, "first_offset_after_restart": after_events[0]["offset"],
                   "recovered_broker": args.resume,
                   "decision_lag_at_stop": stopped["decision_lag"], "final_decision_lag": final["decision_lag"],
                   "final_sink_lag": final["sink_lag"], "final_end_to_end_remaining": final["end_to_end_remaining"],
                   "table": args.table}
        (evidence / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        recovery_note = (
            "Во время первоначальной паузы Kafka стала недоступна. При восстановлении использован "
            "тот же том Kafka, исходные сообщения и сохранённый offset группы.\n\n"
            if args.resume else ""
        )
        (evidence / "REPORT.md").write_text(
            "# Результаты потоковой обработки вакансий аналитиков\n\n"
            f"Модель — отдельный HTTP-бэкенд `{MODEL}` на регулярных выражениях. "
            f"Пауза на каждую вакансию — {PAUSE_SECONDS} с. Эксперимент с нарезкой текста пропущен "
            "по условию для варианта с правилами.\n\n"
            f"Отправлено **{integrity['sent']}** вакансий из Silver. Сортировка по дате и ID по убыванию "
            "предшествует удалению идентичных описаний.\n\n"
            f"Скорость без интервала тестовой остановки — **{throughput} вакансий/мин**. "
            f"Лаг Kafka при остановке — **{stopped['decision_lag']}**, итоговый лаг обеих групп — **0**. "
            "Сквозной остаток считается по уникальным ID, подтверждённым приёмником. "
            "[Снимки метрик](metrics.json), [вывод Kafka](consumer-groups.log).\n\n"
            f"Сервис принудительно остановлен на offset **{offset}**. "
            f"После паузы {pause_elapsed:.1f} с он продолжил с offset **{after_events[0]['offset']}**. "
            "[До остановки](decision-before.log), [после запуска](decision-after.log).\n\n"
            f"{recovery_note}"
            f"В Iceberg **{integrity['iceberg_rows']}** строк, **{integrity['unique_ids']}** уникальных ID, "
            "пропусков и дублей нет. Приёмник подтверждает offset после записи и использует "
            "вставку только для ещё отсутствующих ID. [Выгрузка из Iceberg](answers.csv), "
            "[итоги проверок](summary.json).\n", encoding="utf-8",
        )
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", type=Path, default=DEFAULT_LAKE)
    parser.add_argument("--evidence", type=Path, default=HERE / "evidence")
    parser.add_argument("--broker", default="127.0.0.1:19092")
    parser.add_argument("--docker-in-wsl", action="store_true", help="Run Docker through the default WSL distribution")
    parser.add_argument("--resume", action="store_true", help="Resume a recorded interruption on the same Kafka volume")
    parser.add_argument("--table", default="streaming.vacancy_answers")
    parser.add_argument("--limit", type=int, default=150)
    parser.add_argument("--pause", type=int, default=120)
    args = parser.parse_args()
    with ExitStack() as stack:
        if args.docker_in_wsl:
            keepalive = subprocess.Popen(["wsl.exe", "--exec", "sleep", "infinity"], cwd=ROOT,
                                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            stack.callback(stop_process, keepalive)
        run(args)
