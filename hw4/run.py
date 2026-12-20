import os
import signal
import time
from datetime import datetime
from multiprocessing import get_context

from hw4.coordinator import BASE, FENCING, coordinate, session


def run():
    job = datetime.now().strftime("%Y%m%d-%H%M%S-%f") + f"-f{int(FENCING)}"
    root = "/hw4/" + job
    folder = BASE / "data" / job
    folder.mkdir(parents=True)
    with session() as zk:
        zk.create(root + "/epoch", makepath=True)
        zk.create(root + "/result")

    ctx = get_context("spawn")
    leaders = ctx.Queue()
    primary = ctx.Process(target=coordinate, args=(job, "A", leaders))
    backup = ctx.Process(target=coordinate, args=(job, "B", leaders))
    print(f"{root}  FENCING={int(FENCING)}", flush=True)
    primary.start()
    try:
        leaders.get(timeout=20)
        backup.start()
        deadline = time.monotonic() + 60
        while not (folder / "part-8.json").exists():
            if not primary.is_alive() or time.monotonic() > deadline:
                raise RuntimeError("Первый координатор не дошёл до блока 8")
            time.sleep(0.05)

        os.kill(primary.pid, signal.SIGSTOP)
        paused = time.monotonic()
        print(f"{datetime.now().isoformat(timespec='milliseconds')} SIGSTOP A, после блока 8", flush=True)
        try:
            _, elected = leaders.get(timeout=40)
            print(f"Смена лидера A -> B за {elected - paused:.3f} с", flush=True)
            backup.join(timeout=100)
            if backup.exitcode != 0:
                raise RuntimeError("Запасной координатор не завершил расчёт")
            time.sleep(max(0, 40 - (time.monotonic() - paused)))
        finally:
            os.kill(primary.pid, signal.SIGCONT)
            print(f"SIGCONT A, пауза {time.monotonic() - paused:.3f} с", flush=True)
        primary.join(timeout=60)
        if primary.exitcode != 0:
            raise RuntimeError("Первый координатор не завершил расчёт")
    finally:
        for process in (primary, backup):
            if process.is_alive():
                process.kill()
                process.join()
        leaders.close()

    with session() as zk:
        data, stat = zk.get(root + "/result")
    print(f"Указатель: {data.decode()}, версия {stat.version}")


if __name__ == "__main__":
    run()
