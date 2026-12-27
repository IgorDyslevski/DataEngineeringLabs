import re
from pathlib import Path

import duckdb
import requests
from pyiceberg.catalog.sql import SqlCatalog

REPO_ROOT = Path(__file__).resolve().parent.parent
WAREHOUSE = REPO_ROOT / "hw6" / "warehouse"
CATALOG_DB = WAREHOUSE / "catalog.db"

LLM_URL = "http://127.0.0.1:11234/v1/chat/completions"
MODEL_NAME = "Inkling-2-Mini-MLX-8bit"

GRADE_PROMPT = (
    "Ты классификатор ИТ-вакансий. По названию и описанию определи грейд специалиста. "
    "Ответь строго одним словом из списка: junior, middle, senior, lead."
)
FORMAT_PROMPT = (
    "Ты классификатор ИТ-вакансий. По тексту определи формат работы. "
    "Ответь строго одним вариантом из списка: офис, гибрид, удалённо, не указано. "
    "Если формат работы в тексте явно не указан, ответь: не указано."
)

_SESSION = requests.Session()
_SESSION.trust_env = False


def open_catalog() -> SqlCatalog:
    return SqlCatalog(
        "lake",
        uri=f"sqlite:///{CATALOG_DB}",
        warehouse=WAREHOUSE.as_uri(),
    )


def load_batch(limit: int = 150) -> list[dict]:
    cat = open_catalog()
    arrow = cat.load_table("hh.silver").scan().to_arrow()
    con = duckdb.connect()
    con.register("silver", arrow)
    rows = con.execute(
        """
        WITH ranked AS (
            SELECT
                vacancy_id,
                name,
                description,
                published_at,
                ROW_NUMBER() OVER (
                    PARTITION BY description
                    ORDER BY published_at DESC, vacancy_id DESC
                ) AS rn
            FROM silver
        )
        SELECT vacancy_id, name, description, CAST(published_at AS VARCHAR) AS published_at
        FROM ranked
        WHERE rn = 1
        ORDER BY published_at DESC, vacancy_id DESC
        LIMIT ?
        """,
        [limit],
    ).fetchall()
    return [
        {
            "vacancy_id": int(r[0]),
            "name": str(r[1]),
            "description": str(r[2]),
            "published_at": str(r[3]),
        }
        for r in rows
    ]


def split_chunks(text: str, chunk_size: int = 1000) -> list[str]:
    text = text.strip()
    if len(text) <= chunk_size:
        return [text]
    parts = re.split(r"(?<=[.!?;])\s+", text)
    chunks: list[str] = []
    buf = ""
    for part in parts:
        if not part:
            continue
        if len(part) > chunk_size:
            if buf:
                chunks.append(buf)
                buf = ""
            for i in range(0, len(part), chunk_size):
                chunks.append(part[i : i + chunk_size].strip())
            continue
        candidate = f"{buf} {part}" if buf else part
        if len(candidate) <= chunk_size:
            buf = candidate
        else:
            chunks.append(buf)
            buf = part
    if buf:
        chunks.append(buf)
    return chunks


def _call_llm(system_prompt: str, user_prompt: str) -> str:
    resp = _SESSION.post(
        LLM_URL,
        json={
            "model": MODEL_NAME,
            "temperature": 0.0,
            "reasoning_effort": "minimal",
            "max_tokens": 512,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        },
        timeout=120,
    )
    resp.raise_for_status()
    msg = resp.json()["choices"][0]["message"]
    content = (msg.get("content") or "").strip()
    if not content:
        content = (msg.get("reasoning_content") or "").strip()
    return content


def normalize_grade(raw: str) -> str:
    low = raw.lower()
    for g in ("lead", "senior", "middle", "junior"):
        if re.search(rf"\b{g}\b", low):
            return g
    if "тимлид" in low or "техлид" in low or "ведущ" in low:
        return "lead"
    if "старш" in low:
        return "senior"
    if "младш" in low or "стаж" in low or "ученик" in low:
        return "junior"
    return "middle"


def normalize_work_format(raw: str) -> str:
    low = raw.lower().replace("ё", "е")
    if "гибрид" in low:
        return "гибрид"
    if "удален" in low or "remote" in low:
        return "удалённо"
    if "офис" in low:
        return "офис"
    return "не указано"


def ask_grade(name: str, description: str) -> str:
    prompt = f"Вакансия: {name}\n\nОписание:\n{description}"
    return normalize_grade(_call_llm(GRADE_PROMPT, prompt))


def ask_work_format_whole(name: str, description: str) -> str:
    prompt = f"Вакансия: {name}\n\nОписание:\n{description}"
    return normalize_work_format(_call_llm(FORMAT_PROMPT, prompt))


def ask_work_format_chunked(name: str, description: str, chunk_size: int = 1000) -> tuple[str, list[str]]:
    chunks = split_chunks(description, chunk_size=chunk_size)
    answers = []
    for idx, ch in enumerate(chunks, 1):
        prompt = f"Вакансия: {name}\n\nФрагмент описания ({idx}/{len(chunks)}):\n{ch}"
        answers.append(normalize_work_format(_call_llm(FORMAT_PROMPT, prompt)))
    if "гибрид" in answers or ("удалённо" in answers and "офис" in answers):
        merged = "гибрид"
    elif "удалённо" in answers:
        merged = "удалённо"
    elif "офис" in answers:
        merged = "офис"
    else:
        merged = "не указано"
    return merged, answers
