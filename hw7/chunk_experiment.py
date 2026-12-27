import time
from pathlib import Path

from model_client import (
    MODEL_NAME,
    ask_work_format_chunked,
    ask_work_format_whole,
    load_batch,
)

LOG_PATH = Path(__file__).resolve().parent / "logs" / "chunk_experiment.log"


def main() -> None:
    batch = load_batch(150)
    longest20 = sorted(batch, key=lambda v: len(v["description"]), reverse=True)[:20]

    lines: list[str] = []

    def log(msg: str) -> None:
        print(msg, flush=True)
        lines.append(msg)

    log(f"Модель: {MODEL_NAME}")
    log(f"Отобрано 20 самых длинных вакансий из 150 (длина {len(longest20[-1]['description'])}..{len(longest20[0]['description'])} символов)")
    log("")

    total_whole = 0.0
    total_chunked = 0.0
    changed = 0

    for i, v in enumerate(longest20, 1):
        vid = v["vacancy_id"]
        name = v["name"]
        desc = v["description"]

        t0 = time.perf_counter()
        ans_whole = ask_work_format_whole(name, desc)
        dt_whole = time.perf_counter() - t0
        total_whole += dt_whole

        t1 = time.perf_counter()
        ans_chunked, parts = ask_work_format_chunked(name, desc, chunk_size=1000)
        dt_chunked = time.perf_counter() - t1
        total_chunked += dt_chunked

        diff = ans_whole != ans_chunked
        if diff:
            changed += 1
        mark = "ИЗМЕНИЛСЯ" if diff else "совпал"
        log(
            f"{i:2d}. id={vid} | len={len(desc):4d} | чанков={len(parts)} | "
            f"целиком={ans_whole:<10} ({dt_whole:4.2f}s) | "
            f"чанки={ans_chunked:<10} ({dt_chunked:4.2f}s) {parts} | {mark}"
        )

    ratio = total_chunked / total_whole if total_whole > 0 else 0.0
    log("")
    log(f"Итого изменилось ответов: {changed} из 20")
    log(f"Суммарное время (целиком): {total_whole:.2f} с (среднее {total_whole / 20:.2f} с/вак.)")
    log(f"Суммарное время (чанки):   {total_chunked:.2f} с (среднее {total_chunked / 20:.2f} с/вак.)")
    log(f"Рост времени при нарезке:  в {ratio:.2f} раза")

    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    LOG_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
