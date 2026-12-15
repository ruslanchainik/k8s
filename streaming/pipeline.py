"""Producer, rules backend, Kafka decision service and Iceberg sink."""

import argparse
import csv
import json
import re
import time
from datetime import datetime, timezone
from html import unescape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import Request, urlopen

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from sqlalchemy.engine import URL

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LAKE = ROOT / "data" / "lakehouse-handoff"
SILVER = "silver.analyst_vacancies"
VACANCIES, ANSWERS = "vacancies", "answers"
DECISIONS, SINK = "vacancy-decisions-hw7", "vacancy-iceberg-hw7"
BACKEND_PORT = 19080
PAUSE_SECONDS = 1.2
MODEL = "regex-ru-en-v1"
ANSWER_SCHEMA = pa.schema([
    ("vacancy_id", pa.int64()), ("grade", pa.string()), ("work_format", pa.string()),
    ("model", pa.string()), ("answered_at", pa.string()),
])
GRADE = {
    "junior": r"junior|jr\.?|джун\w*|младш\w*|стаж[её]р\w*",
    "middle": r"middle|mid[- ]level|мидл\w*|миддл\w*",
    "senior": r"senior|sr\.?|сеньор\w*|сениор\w*|старш\w*",
    "lead": r"lead|team\s*lead|тимлид\w*|лид\w*|ведущ\w*|руководител\w*",
}
FORMAT = {
    "гибрид": r"гибрид\w*|hybrid|офис\s*[/+]\s*удал[её]н\w*|частично\s+удал[её]н\w*",
    "удалённо": r"удал[её]н\w*|дистанцион\w*|remote|work\s+from\s+home",
    "офис": r"офис\w*|on[- ]?site",
}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def log(**fields):
    print(json.dumps({"at": now(), **fields}, ensure_ascii=False), flush=True)


def catalog(lake):
    lake = lake.resolve()
    database = lake / "catalog.db"
    if not database.is_file():
        raise FileNotFoundError(database)
    options = {"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"} if lake.drive else {}
    return load_catalog(
        "lake", type="sql", uri=URL.create("sqlite", database=database.as_posix()).render_as_string(),
        warehouse=(lake / "warehouse").as_uri(), **options,
    )


def select_vacancies(lake, limit):
    if limit < 150:
        raise ValueError("The batch must contain at least 150 vacancies")
    store = catalog(lake)
    try:
        rows = store.load_table(SILVER).scan(
            selected_fields=("published_at", "vacancy_id", "name", "description"),
        ).to_arrow().sort_by([("published_at", "descending"), ("vacancy_id", "descending")])
    finally:
        store.engine.dispose()
    seen = set()
    selected = []
    for row in rows.to_pylist():
        value = row["description"]
        if value in seen:
            continue
        seen.add(value)
        selected.append({**row, "published_at": row["published_at"].isoformat(), "description": value or ""})
        if len(selected) == limit:
            return selected
    raise ValueError(f"Only {len(selected)} distinct descriptions in Silver")


def classify(name, description, pause=PAUSE_SECONDS):
    time.sleep(pause)
    title = name.lower().replace("ё", "е")
    body = re.sub(r"<[^>]*>", " ", unescape(description)).lower().replace("ё", "е")
    body = re.sub(r"\b(?:без|нет|исключаем|не\s+предусмотрен\w*)\s+(?:возможности\s+)?(?:удален\w*|гибрид\w*)", " ", body)
    body = re.sub(r"\b(?:удален\w*|гибрид\w*)(?:\s+работ\w*)?\s+не\s+"
                  r"(?:предусмотрен\w*|возмож\w*|доступ\w*)", " ", body)
    grade = "unknown"
    for value in (title, body):
        hits = [(match.start(), label) for label, pattern in GRADE.items()
                if (match := re.search(rf"\b(?:{pattern})\b", value))]
        if hits:
            grade = min(hits)[1]
            break
    work_format = next((label for label, pattern in FORMAT.items()
                        if re.search(rf"\b(?:{pattern})\b", f"{title} {body}")), "не указано")
    return {"grade": grade, "work_format": work_format, "model": MODEL}


class RulesHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            self.respond(200, {"model": MODEL})
        else:
            self.respond(404, {})

    def do_POST(self):
        if self.path != "/classify":
            self.respond(404, {})
            return
        try:
            row = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            result = classify(row["name"], row["description"])
        except (KeyError, ValueError, TypeError, AttributeError):
            self.respond(400, {"error": "Expected name and description strings"})
            return
        self.respond(200, result)

    def respond(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def publish(producer, topic, row):
    delivered = []
    producer.produce(topic, key=str(row["vacancy_id"]).encode(),
                     value=json.dumps(row, ensure_ascii=False).encode(), on_delivery=lambda err, msg: delivered.append((err, msg)))
    if producer.flush(30) or len(delivered) != 1 or delivered[0][0] is not None:
        raise RuntimeError(f"Kafka did not acknowledge {topic}/{row['vacancy_id']}: {delivered}")
    return delivered[0][1].offset()


def consumer(broker, group, topic):
    from confluent_kafka import Consumer

    client = Consumer({"bootstrap.servers": broker, "group.id": group, "auto.offset.reset": "earliest",
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "session.timeout.ms": 10000})
    client.subscribe([topic])
    return client


def consume(client, handler):
    try:
        while True:
            msg = client.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            row = json.loads(msg.value())
            if msg.key() != str(row["vacancy_id"]).encode():
                raise ValueError("Kafka key and vacancy_id differ")
            fields = handler(row)
            committed = client.commit(message=msg, asynchronous=False)
            if any(partition.error for partition in committed or ()):
                raise RuntimeError(f"Offset commit failed: {committed}")
            log(event="committed", vacancy_id=row["vacancy_id"], offset=msg.offset(), **fields)
    finally:
        client.close()


def send_batch(broker, batch):
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": broker, "enable.idempotence": True, "message.timeout.ms": 30000})
    for row in json.loads(batch.read_text(encoding="utf-8")):
        payload = {key: row[key] for key in ("vacancy_id", "name", "description")}
        payload["sent_at"] = now()
        offset = publish(producer, VACANCIES, payload)
        log(event="sent", vacancy_id=row["vacancy_id"], offset=offset)


def decide(broker):
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": broker, "enable.idempotence": True, "message.timeout.ms": 30000})

    def handle(row):
        request = Request(f"http://127.0.0.1:{BACKEND_PORT}/classify",
                          data=json.dumps(row, ensure_ascii=False).encode(),
                          headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=30) as response:
            prediction = json.load(response)
        answer = {"vacancy_id": row["vacancy_id"], **prediction, "answered_at": now()}
        return {"answer_offset": publish(producer, ANSWERS, answer)}

    consume(consumer(broker, DECISIONS, VACANCIES), handle)


def sink(broker, lake, table_name):
    store = catalog(lake)
    namespace, _ = table_name.split(".", 1)
    store.create_namespace_if_not_exists(namespace)
    table = store.create_table_if_not_exists(table_name, schema=ANSWER_SCHEMA)

    def handle(row):
        if (row.keys() != set(ANSWER_SCHEMA.names) or row["grade"] not in {*GRADE, "unknown"}
                or row["work_format"] not in {*FORMAT, "не указано"}):
            raise ValueError(f"Invalid answer for vacancy {row['vacancy_id']}")
        table.refresh()
        result = table.upsert(pa.Table.from_pylist([row], schema=ANSWER_SCHEMA),
                              join_cols=["vacancy_id"], when_matched_update_all=False)
        return {"inserted": result.rows_inserted}

    consume(consumer(broker, SINK, ANSWERS), handle)


def export_answers(lake, table, batch, output):
    store = catalog(lake)
    try:
        rows = store.load_table(table).scan().to_arrow().to_pylist()
    finally:
        store.engine.dispose()
    sent = [row["vacancy_id"] for row in json.loads(batch.read_text(encoding="utf-8"))]
    ids = {row["vacancy_id"] for row in rows}
    result = {"sent": len(sent), "iceberg_rows": len(rows), "unique_ids": len(ids),
              "missing_ids": sorted(set(sent) - ids), "unexpected_ids": sorted(ids - set(sent)),
              "duplicates": len(rows) - len(ids)}
    if result["missing_ids"] or result["unexpected_ids"] or result["duplicates"]:
        raise ValueError(result)
    order = {vacancy_id: ix for ix, vacancy_id in enumerate(sent)}
    with output.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=ANSWER_SCHEMA.names)
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda row: order[row["vacancy_id"]]))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=["prepare", "backend", "producer", "decision", "sink"])
    parser.add_argument("--lake", type=Path, default=DEFAULT_LAKE)
    parser.add_argument("--batch", type=Path, default=Path("data/streaming-batch.json"))
    parser.add_argument("--broker", default="127.0.0.1:19092")
    parser.add_argument("--table", default="streaming.vacancy_answers")
    parser.add_argument("--limit", type=int, default=150)
    args = parser.parse_args()
    if args.role == "prepare":
        rows = select_vacancies(args.lake, args.limit)
        args.batch.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
        log(event="selected", count=len(rows), first=rows[0]["vacancy_id"], last=rows[-1]["vacancy_id"])
    elif args.role == "backend":
        with ThreadingHTTPServer(("127.0.0.1", BACKEND_PORT), RulesHandler) as server:
            server.serve_forever()
    elif args.role == "producer":
        send_batch(args.broker, args.batch)
    elif args.role == "decision":
        decide(args.broker)
    else:
        sink(args.broker, args.lake, args.table)


if __name__ == "__main__":
    main()
