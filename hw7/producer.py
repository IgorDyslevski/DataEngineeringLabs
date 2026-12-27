import json
import time
from datetime import datetime
from pathlib import Path

from confluent_kafka import Producer

from model_client import load_batch

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
TOPIC = "vacancies"
LOG_PATH = Path(__file__).resolve().parent / "logs" / "producer.log"


def main() -> None:
    batch = load_batch(150)
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})

    lines: list[str] = []

    def log(msg: str) -> None:
        print(msg, flush=True)
        lines.append(msg)

    t0 = time.perf_counter()
    log(f"[{datetime.now().isoformat(timespec='seconds')}] Подготовлено вакансий: {len(batch)} (даты {batch[-1]['published_at']} .. {batch[0]['published_at']})")

    for i, v in enumerate(batch, 1):
        payload = {
            "vacancy_id": v["vacancy_id"],
            "name": v["name"],
            "description": v["description"],
            "sent_at": datetime.now().isoformat(timespec="seconds"),
        }
        producer.produce(
            TOPIC,
            key=str(v["vacancy_id"]).encode("utf-8"),
            value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        )
        producer.poll(0)
        if i in (1, 50, 100, 150):
            log(f"[{datetime.now().isoformat(timespec='seconds')}] Отправлено {i}/{len(batch)}: vacancy_id={v['vacancy_id']}, name={v['name']}")

    producer.flush(30)
    dt = time.perf_counter() - t0
    log(f"[{datetime.now().isoformat(timespec='seconds')}] Готово: отправлено {len(batch)} сообщений в топик '{TOPIC}' за {dt:.2f} с")

    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    LOG_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
