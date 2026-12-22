import csv
import json
import os
import re
import resource
import sys
import time
from collections import Counter
from itertools import combinations

import boto3
from botocore.config import Config

csv.field_size_limit(10 * 1024 * 1024)

ENDPOINT = os.getenv("S3_ENDPOINT", "http://rustfs:9000")
KEY = os.getenv("S3_KEY", "rustfsadmin")
BUCKET = os.getenv("S3_BUCKET", "hh-lake")
DATA_KEY = os.getenv("DATA_KEY", "it_vacancies_2024.csv")
PART_PREFIX = os.getenv("PART_PREFIX", "hw5/parts")
CHUNK_MB = int(os.getenv("CHUNK_MB", "32"))
MODE = os.getenv("MODE", "full")
TOTAL_PARTS = int(os.getenv("TOTAL_PARTS", "4"))
PART_INDEX = int(os.getenv("JOB_COMPLETION_INDEX", os.getenv("PART_INDEX", "0")))

TARGET_ROLE = "Программист, разработчик"
JAVA_RE = re.compile(r"\bjava\b", re.IGNORECASE)


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=KEY,
        aws_secret_access_key=KEY,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )


def read_chunk(cli, start, end, data_start, total_size):
    fetch_start = start - 1 if start > data_start else start
    raw = cli.get_object(Bucket=BUCKET, Key=DATA_KEY, Range=f"bytes={fetch_start}-{end}")["Body"].read()
    if start > data_start:
        nl = raw.find(b"\n")
        if nl == -1:
            return []
        raw = raw[nl + 1 :]
    if end + 1 < total_size and not raw.endswith(b"\n"):
        tail_end = min(end + 65536, total_size - 1)
        tail = cli.get_object(Bucket=BUCKET, Key=DATA_KEY, Range=f"bytes={end + 1}-{tail_end}")["Body"].read()
        nl = tail.find(b"\n")
        raw += tail[:nl] if nl != -1 else tail
    return raw.decode("utf-8", errors="replace").splitlines()


def csv_meta(cli):
    total_size = int(cli.head_object(Bucket=BUCKET, Key=DATA_KEY)["ContentLength"])
    head_raw = cli.get_object(Bucket=BUCKET, Key=DATA_KEY, Range="bytes=0-4095")["Body"].read()
    nl = head_raw.find(b"\n")
    header = head_raw[:nl].decode("utf-8").rstrip("\r")
    cols = {name: i for i, name in enumerate(next(csv.reader([header])))}
    return total_size, nl + 1, (cols["role"], cols["name"], cols["key_skills"])


def count_chunks(cli, indices=None):
    total_size, data_start, columns = csv_meta(cli)
    i_role, i_name, i_skills = columns
    step = CHUNK_MB * 1024 * 1024
    starts = list(range(data_start, total_size, step))
    selected = range(len(starts)) if indices is None else indices
    pairs = Counter()
    matched = 0
    for idx in selected:
        start = starts[idx]
        end = min(start + step, total_size) - 1
        for row in csv.reader(read_chunk(cli, start, end, data_start, total_size)):
            if len(row) <= max(columns):
                continue
            if row[i_role] == TARGET_ROLE and JAVA_RE.search(row[i_name]):
                matched += 1
                skills = sorted({s.strip().lower() for s in row[i_skills].split(";") if s.strip()})
                pairs.update(combinations(skills, 2))
    return matched, pairs, len(starts)


def peak_mib():
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss / (1024**2 if sys.platform == "darwin" else 1024)


def show_top(label, matched, pairs, elapsed):
    print(f"{label}: vacancies={matched}, pairs={len(pairs)}, occurrences={sum(pairs.values())}")
    print(f"time={elapsed:.2f}s, peak_rss={peak_mib():.1f} MiB")
    for rank, ((a, b), count) in enumerate(pairs.most_common(10), 1):
        print(f"{rank:2d}. {a} + {b}: {count}")


def main():
    t0 = time.perf_counter()
    cli = s3_client()

    if MODE == "full":
        matched, pairs, n_chunks = count_chunks(cli)
        show_top(f"full ({n_chunks} chunks)", matched, pairs, time.perf_counter() - t0)
    elif MODE == "part":
        total_size, data_start, _ = csv_meta(cli)
        n_chunks = len(range(data_start, total_size, CHUNK_MB * 1024 * 1024))
        mine = [i for i in range(n_chunks) if i % TOTAL_PARTS == PART_INDEX]
        matched, pairs, _ = count_chunks(cli, mine)
        payload = {"matched": matched, "pairs": [[a, b, c] for (a, b), c in pairs.items()]}
        key = f"{PART_PREFIX}/part-{PART_INDEX}.json"
        cli.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        print(f"part {PART_INDEX}/{TOTAL_PARTS}: chunks={len(mine)}, vacancies={matched}, pairs={len(pairs)}, time={time.perf_counter() - t0:.2f}s, peak_rss={peak_mib():.1f} MiB")
    elif MODE == "merge":
        pairs = Counter()
        matched = 0
        for idx in range(TOTAL_PARTS):
            data = json.loads(cli.get_object(Bucket=BUCKET, Key=f"{PART_PREFIX}/part-{idx}.json")["Body"].read())
            matched += data["matched"]
            for a, b, count in data["pairs"]:
                pairs[(a, b)] += count
        show_top(f"merge ({TOTAL_PARTS} parts)", matched, pairs, time.perf_counter() - t0)
    else:
        raise ValueError(f"Unknown MODE={MODE}")


if __name__ == "__main__":
    main()
