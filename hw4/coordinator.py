import csv
import json
import logging
import os
import time
from collections import Counter
from contextlib import contextmanager
from itertools import combinations
from pathlib import Path
from threading import Event

from kazoo.client import KazooClient
from kazoo.exceptions import BadVersionError, NodeExistsError

from hw3 import vacancies

BASE = Path(__file__).resolve().parent
HOSTS = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183"
BLOCK = 32 * 1024 * 1024
FENCING = os.getenv("FENCING", "0") == "1"
log = logging.getLogger("coordinator")


@contextmanager
def session():
    zk = KazooClient(hosts=HOSTS, timeout=10)
    zk.start()
    try:
        yield zk
    finally:
        zk.stop()
        zk.close()


def elect(zk, root, name):
    while True:
        tx = zk.transaction()
        tx.create(root + "/leader", name.encode(), ephemeral=True)
        tx.set_data(root + "/epoch", name.encode())
        leader, epoch = tx.commit()
        if isinstance(leader, NodeExistsError):
            released = Event()
            log.info("ожидаю освобождения /leader")
            if zk.exists(root + "/leader", watch=lambda event: released.set()):
                released.wait(timeout=15)
            continue
        if isinstance(leader, Exception):
            raise leader
        if isinstance(epoch, Exception):
            raise epoch
        return epoch.version


def count_block(client, start, end, first, size, columns):
    role, title, skills = columns
    lines = vacancies.read_chunk_lines(client, start, end, first, size)
    pairs = Counter()
    matched = 0
    for row in csv.reader(lines):
        if len(row) <= max(columns):
            continue
        if row[role] == vacancies.TARGET_ROLE and vacancies.JAVA_RE.search(row[title]):
            matched += 1
            pairs.update(combinations(vacancies.parse_skills(row[skills]), 2))
    return matched, [[a, b, count] for (a, b), count in pairs.items()]


def calculate(folder):
    client = vacancies.s3_client()
    source = dict(Bucket=vacancies.BUCKET, Key=vacancies.DATA_KEY)
    size = client.head_object(**source)["ContentLength"]
    header = client.get_object(**source, Range="bytes=0-4095")["Body"].read().split(b"\n", 1)[0]
    first = len(header) + 1
    fields = next(csv.reader([header.decode("utf-8").rstrip("\r")]))
    columns = [fields.index(field) for field in ("role", "name", "key_skills")]
    starts = range(first, size, BLOCK)
    pairs = Counter()
    matched = restored = 0
    for i, start in enumerate(starts, 1):
        part = folder / f"part-{i}.json"
        if part.exists():
            n, counts = json.loads(part.read_bytes())
            restored += 1
        else:
            if i == restored + 1:
                log.info("чекпоинт %d/%d, начинаю с блока %d", restored, len(starts), i)
            end = min(start + BLOCK, size) - 1
            n, counts = count_block(client, start, end, first, size, columns)
            tmp = part.with_suffix(".tmp")
            tmp.write_text(json.dumps([n, counts], ensure_ascii=False), encoding="utf-8")
            tmp.replace(part)
            log.info("сохранён блок %d/%d, вакансий %d", i, len(starts), n)
            time.sleep(1)
        matched += n
        for a, b, count in counts:
            pairs[a, b] += count

    expected = client.get_object(Bucket=vacancies.BUCKET, Key="results/skills_2.json")["Body"].read()
    reference = {tuple(row["skills"]): row["count"] for row in json.loads(expected)}
    if pairs != reference:
        raise ValueError("Частоты пар отличаются от ДЗ 3")
    log.info("из чекпоинта %d, посчитано %d блоков", restored, len(starts) - restored)
    log.info("ДЗ 3 совпало: вакансий %d, пар %d, вхождений %d, Java + Spring Framework %d",
             matched, len(pairs), sum(pairs.values()), pairs["java", "spring framework"])
    result = folder / "pairs.json"
    if not result.exists():
        rows = [{"skills": key, "count": n} for key, n in pairs.most_common()]
        result.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    return result.relative_to(BASE).as_posix()


def publish(root, name, epoch, result):
    pointer = json.dumps({"owner": name, "epoch": epoch, "file": result}).encode()
    with session() as zk:
        tx = zk.transaction()
        if FENCING:
            tx.check(root + "/epoch", version=epoch)
        tx.set_data(root + "/result", pointer)
        changes = tx.commit()
        for change in changes:
            if isinstance(change, Exception):
                raise change
        return changes[-1].version


def coordinate(job, name, leaders):
    logs = BASE / "logs"
    logs.mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s {name} %(message)s",
        handlers=[logging.FileHandler(logs / f"{job}-{name}.log", encoding="utf-8"),
                  logging.StreamHandler()],
    )
    logging.getLogger("kazoo").setLevel(logging.WARNING)
    root = "/hw4/" + job
    log.info("PID %d, FENCING=%d, сессия 10 с", os.getpid(), FENCING)
    with session() as zk:
        epoch = elect(zk, root, name)
        leaders.put((name, time.monotonic()))
        log.info("стал лидером, эпоха %d", epoch)
        result = calculate(BASE / "data" / job)
        try:
            version = publish(root, name, epoch, result)
        except BadVersionError:
            log.info("BadVersionError: запись отклонена, устаревшая эпоха %d", epoch)
        else:
            log.info("записал результат, эпоха %d, версия указателя %d", epoch, version)
