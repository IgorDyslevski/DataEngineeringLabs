import csv
import json
import re
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from itertools import combinations

import boto3
import duckdb
from botocore.config import Config

csv.field_size_limit(10 * 1024 * 1024)

ENDPOINT = "http://localhost:9000"
KEY = "rustfsadmin"
BUCKET = "hh-lake"
DATA_KEY = "it_vacancies_2024.csv"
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


def parse_skills(raw: str) -> list[str]:
    return sorted({s.strip().lower() for s in raw.split(";") if s.strip()}) if raw else []


def read_chunk_lines(cli, start: int, end: int, data_start: int, total_size: int) -> list[str]:
    fetch_start = start - 1 if start > data_start else start
    raw = cli.get_object(Bucket=BUCKET, Key=DATA_KEY, Range=f"bytes={fetch_start}-{end}")["Body"].read()

    if start > data_start:
        nl = raw.find(b"\n")
        if nl == -1:
            return []
        raw = raw[nl + 1 :]

    if end + 1 < total_size and not raw.endswith(b"\n"):
        tail = cli.get_object(Bucket=BUCKET, Key=DATA_KEY, Range=f"bytes={end + 1}-{min(end + 65536, total_size - 1)}")["Body"].read()
        nl = tail.find(b"\n")
        raw += tail[:nl] if nl != -1 else tail

    return raw.decode("utf-8", errors="replace").splitlines()


def run_mapreduce(
    chunk_mb: int = 32, workers: int = 4, upload: bool = True, fail_chunk: int | None = None
) -> dict:
    cli = s3_client()
    total_size = int(cli.head_object(Bucket=BUCKET, Key=DATA_KEY)["ContentLength"])
    head_raw = cli.get_object(Bucket=BUCKET, Key=DATA_KEY, Range="bytes=0-4095")["Body"].read()
    nl = head_raw.find(b"\n")
    header = head_raw[:nl].decode("utf-8").rstrip("\r")
    cols = {name: i for i, name in enumerate(next(csv.reader([header])))}
    data_start = nl + 1
    i_role, i_name, i_skills = cols["role"], cols["name"], cols["key_skills"]

    def _map_chunk(start: int, end: int):
        c1, c2, c3 = Counter(), Counter(), Counter()
        rows = matched = 0
        for row in csv.reader(read_chunk_lines(cli, start, end, data_start, total_size)):
            rows += 1
            if len(row) <= max(i_role, i_name, i_skills):
                continue
            if row[i_role] != TARGET_ROLE or not JAVA_RE.search(row[i_name]):
                continue
            matched += 1
            skills = parse_skills(row[i_skills])
            c1.update(skills)
            c2.update(combinations(skills, 2))
            c3.update(combinations(skills, 3))
        return rows, matched, c1, c2, c3

    def with_retry(chunk):
        idx, start, end = chunk
        try:
            if idx == fail_chunk:
                raise RuntimeError(f"Simulated mapper failure on chunk {idx}")
            return _map_chunk(start, end)
        except Exception as exc:
            print(f"Chunk {idx} failed ({exc}); retrying...")
            return _map_chunk(start, end)

    step = chunk_mb * 1024 * 1024
    chunks = (
        (idx, start, min(start + step, total_size) - 1)
        for idx, start in enumerate(range(data_start, total_size, step))
    )
    c1, c2, c3 = Counter(), Counter(), Counter()
    rows = matched = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for chunk_rows, chunk_matched, singles, pairs, triples in pool.map(with_retry, chunks):
            rows += chunk_rows
            matched += chunk_matched
            c1.update(singles)
            c2.update(pairs)
            c3.update(triples)

    if upload:
        for k, cnt in [(1, c1), (2, c2), (3, c3)]:
            items = [
                {"skills": [key] if k == 1 else list(key), "count": val}
                for key, val in cnt.most_common()
            ]
            cli.put_object(
                Bucket=BUCKET,
                Key=f"results/skills_{k}.json",
                Body=json.dumps(items, ensure_ascii=False).encode("utf-8"),
            )

    return {"rows": rows, "matched": matched, 1: c1, 2: c2, 3: c3}


def connect_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("LOAD httpfs")
    con.execute("SET enable_external_file_cache = false")
    con.execute(f"""
        CREATE SECRET s3 (
            TYPE S3, KEY_ID '{KEY}', SECRET '{KEY}',
            ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false
        )
    """)
    return con


def load_java_table(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        f'''
        CREATE TEMP TABLE java_vacancies AS
        WITH raw AS (
            SELECT
                area, key_skills, experience,
                TRY_CAST(NULLIF(trim(salary_from), '') AS DOUBLE) AS s_from,
                TRY_CAST(NULLIF(trim(salary_to), '') AS DOUBLE) AS s_to,
                upper(trim(coalesce(currency, ''))) AS cur,
                lower(trim(coalesce(gross, ''))) AS is_gross
            FROM read_csv(
                's3://{BUCKET}/{DATA_KEY}', header=true, delim=',', quote='"', escape='"',
                strict_mode=false, null_padding=true, all_varchar=true
            )
            WHERE role = '{TARGET_ROLE}' AND regexp_matches(coalesce(name, ''), '(?i)\\bjava\\b')
        )
        SELECT
            area, experience,
            list_sort(list_distinct(list_filter(
                list_transform(string_split(coalesce(key_skills, ''), ';'), lambda x: lower(trim(x))),
                lambda x: x <> ''
            ))) AS skills,
            CASE
                WHEN cur NOT IN ('RUR', 'RUB', 'USD', 'EUR', 'KZT', 'BYR') OR coalesce(s_from, s_to) IS NULL THEN NULL
                ELSE (CASE WHEN s_from > 0 AND s_to > 0 THEN (s_from + s_to) / 2.0
                           ELSE coalesce(NULLIF(s_from, 0), NULLIF(s_to, 0)) END)
                    * (CASE WHEN is_gross = 'true' THEN 0.87 ELSE 1.0 END)
                    * (CASE cur WHEN 'RUR' THEN 1.0 WHEN 'RUB' THEN 1.0 WHEN 'USD' THEN 92.0
                                WHEN 'EUR' THEN 100.0 WHEN 'KZT' THEN 0.20 ELSE 28.0 END)
            END AS salary_rur
        FROM raw;
        '''
    )


def duckdb_counts(con: duckdb.DuckDBPyConnection) -> dict[int, dict]:
    singles = con.execute("""
        SELECT s, count(*) FROM java_vacancies, unnest(skills) t(s) GROUP BY 1
    """).fetchall()
    pairs = con.execute("""
        WITH t AS (SELECT skills, len(skills) n FROM java_vacancies WHERE len(skills) >= 2)
        SELECT skills[i], skills[j], count(*)
        FROM t, generate_series(1, n) a(i), generate_series(i + 1, n) b(j)
        GROUP BY 1, 2
    """).fetchall()
    triples = con.execute("""
        WITH t AS (SELECT skills, len(skills) n FROM java_vacancies WHERE len(skills) >= 3)
        SELECT skills[i], skills[j], skills[k], count(*)
        FROM t, generate_series(1, n) a(i), generate_series(i + 1, n) b(j),
             generate_series(j + 1, n) c(k)
        GROUP BY 1, 2, 3
    """).fetchall()
    return {
        1: dict(singles),
        2: {(a, b): n for a, b, n in pairs},
        3: {(a, b, c): n for a, b, c, n in triples},
    }


def measure(method: str) -> tuple[float, float]:
    start = time.perf_counter()
    if method == "MapReduce":
        run_mapreduce(upload=False)
    elif method == "DuckDB":
        with connect_duckdb() as con:
            con.execute("SET enable_progress_bar = false")
            load_java_table(con)
            duckdb_counts(con)
    else:
        raise ValueError(method)
    seconds = time.perf_counter() - start

    if sys.platform == "win32":
        import psutil

        peak_mib = psutil.Process().memory_info().peak_wset / 1024**2
    else:
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        peak_mib = peak / (1024**2 if sys.platform == "darwin" else 1024)
    return seconds, peak_mib
