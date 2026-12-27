import json
import signal
import time
from datetime import datetime
from pathlib import Path

from confluent_kafka import Consumer, Producer

from model_client import MODEL_NAME, ask_grade, ask_work_format_whole

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
IN_TOPIC = "vacancies"
OUT_TOPIC = "answers"
GROUP_ID = "hw7-decision-group"

LOG_PATH = Path(__file__).resolve().parent / "logs" / "decision_service.log"

running = True


def _stop_handler(*_) -> None:
    global running
    running = False


def main() -> None:
    signal.signal(signal.SIGINT, _stop_handler)
    signal.signal(signal.SIGTERM, _stop_handler)

    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    log_file = LOG_PATH.open("a", encoding="utf-8")

    def log(msg: str) -> None:
        line = f"[{datetime.now().isoformat(timespec='seconds')}] {msg}"
        print(line, flush=True)
        log_file.write(line + "\n")
        log_file.flush()

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 120000,
        }
    )
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    consumer.subscribe([IN_TOPIC])

    log(f"Старт Decision Service: group={GROUP_ID}, model={MODEL_NAME}, in={IN_TOPIC}, out={OUT_TOPIC}")
    t_start = time.monotonic()
    processed = 0

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log(f"Ошибка Kafka: {msg.error()}")
                continue

            v = json.loads(msg.value().decode("utf-8"))
            t0 = time.perf_counter()
            grade = ask_grade(v["name"], v["description"])
            work_format = ask_work_format_whole(v["name"], v["description"])
            dt = time.perf_counter() - t0

            answer = {
                "vacancy_id": int(v["vacancy_id"]),
                "grade": grade,
                "work_format": work_format,
                "model": MODEL_NAME,
                "answered_at": datetime.now().isoformat(timespec="seconds"),
            }
            producer.produce(
                OUT_TOPIC,
                key=str(answer["vacancy_id"]).encode("utf-8"),
                value=json.dumps(answer, ensure_ascii=False).encode("utf-8"),
            )
            producer.flush(30)
            consumer.commit(message=msg, asynchronous=False)

            processed += 1
            elapsed_min = (time.monotonic() - t_start) / 60.0
            speed = processed / elapsed_min if elapsed_min > 0 else 0.0
            log(
                f"offset={msg.offset():3d} | id={answer['vacancy_id']} | "
                f"grade={grade:<6} | format={work_format:<10} | "
                f"dt={dt:4.1f}s | done={processed:3d} | speed={speed:4.1f} вак/мин"
            )
    finally:
        consumer.close()
        total_min = (time.monotonic() - t_start) / 60.0
        avg_speed = processed / total_min if total_min > 0 else 0.0
        log(f"Остановка Decision Service: обработано в этом запуске={processed}, средняя скорость={avg_speed:.2f} вак/мин")
        log_file.close()


if __name__ == "__main__":
    main()
