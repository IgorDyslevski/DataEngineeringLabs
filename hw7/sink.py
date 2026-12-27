import csv
import json
import signal
import sys
import time
from datetime import datetime
from pathlib import Path

import pyarrow as pa
from confluent_kafka import Consumer
from pyiceberg.exceptions import NoSuchTableError

from model_client import open_catalog

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
TOPIC = "answers"
GROUP_ID = "hw7-sink-group"
TABLE_NAME = "hh.answers"
BATCH_SIZE = 10
EXPECTED_TOTAL = 150

HW7_DIR = Path(__file__).resolve().parent
LOG_PATH = HW7_DIR / "logs" / "sink.log"
EXPORT_PATH = HW7_DIR / "answers.csv"

ARROW_SCHEMA = pa.schema(
    [
        pa.field("vacancy_id", pa.int64(), nullable=False),
        pa.field("grade", pa.string(), nullable=False),
        pa.field("work_format", pa.string(), nullable=False),
        pa.field("model", pa.string(), nullable=False),
        pa.field("answered_at", pa.string(), nullable=False),
    ]
)

running = True


def _stop_handler(*_) -> None:
    global running
    running = False


def get_or_create_table(cat, reset: bool = False):
    if reset:
        try:
            cat.drop_table(TABLE_NAME)
        except NoSuchTableError:
            pass
    try:
        return cat.load_table(TABLE_NAME)
    except NoSuchTableError:
        return cat.create_table(TABLE_NAME, schema=ARROW_SCHEMA)


def main() -> None:
    signal.signal(signal.SIGINT, _stop_handler)
    signal.signal(signal.SIGTERM, _stop_handler)

    reset = "--reset" in sys.argv
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    log_file = LOG_PATH.open("w" if reset else "a", encoding="utf-8")

    def log(msg: str) -> None:
        line = f"[{datetime.now().isoformat(timespec='seconds')}] {msg}"
        print(line, flush=True)
        log_file.write(line + "\n")
        log_file.flush()

    cat = open_catalog()
    table = get_or_create_table(cat, reset=reset)

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 120000,
        }
    )
    consumer.subscribe([TOPIC])
    log(f"Запущен Consumer/Sink: group={GROUP_ID}, topic={TOPIC}, table={TABLE_NAME}, reset={reset}")

    seen_ids = set(table.scan().to_arrow()["vacancy_id"].to_pylist())
    buf: list[dict] = []
    last_msg = None
    last_flush = time.monotonic()

    def flush_batch() -> None:
        nonlocal buf, last_msg, last_flush
        if buf:
            pa_tbl = pa.Table.from_pylist(buf, schema=ARROW_SCHEMA)
            table.append(pa_tbl)
            log(f"Записан батч {len(buf)} строк в Iceberg {TABLE_NAME} (всего в таблице: {len(seen_ids)}, offset={last_msg.offset()})")
            buf = []
        if last_msg is not None:
            consumer.commit(message=last_msg, asynchronous=False)
            last_msg = None
        last_flush = time.monotonic()

    try:
        while running and len(seen_ids) < EXPECTED_TOTAL:
            msg = consumer.poll(1.0)
            if msg is None:
                if (buf or last_msg is not None) and (time.monotonic() - last_flush >= 30.0):
                    flush_batch()
                continue
            if msg.error():
                log(f"Ошибка Kafka: {msg.error()}")
                continue
            rec = json.loads(msg.value().decode("utf-8"))
            vid = int(rec["vacancy_id"])
            last_msg = msg
            if vid in seen_ids:
                log(f"Пропуск дубля vacancy_id={vid} (offset={msg.offset()})")
                continue
            seen_ids.add(vid)
            buf.append(
                {
                    "vacancy_id": vid,
                    "grade": str(rec["grade"]),
                    "work_format": str(rec["work_format"]),
                    "model": str(rec["model"]),
                    "answered_at": str(rec["answered_at"]),
                }
            )
            if len(buf) >= BATCH_SIZE:
                flush_batch()
        flush_batch()
    finally:
        consumer.close()

    rows = cat.load_table(TABLE_NAME).scan().to_arrow().to_pylist()
    ids = [r["vacancy_id"] for r in rows]
    unique_ids = set(ids)
    duplicates = len(ids) - len(unique_ids)
    log(f"Итоговая проверка Iceberg {TABLE_NAME}: всего строк={len(rows)}, уникальных vacancy_id={len(unique_ids)}, дублей={duplicates}")

    rows.sort(key=lambda r: r["answered_at"])
    with EXPORT_PATH.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=ARROW_SCHEMA.names)
        writer.writeheader()
        writer.writerows(rows)
    log(f"Выгружен файл ответов: {EXPORT_PATH.name} ({len(rows)} строк)")
    log_file.close()


if __name__ == "__main__":
    main()
