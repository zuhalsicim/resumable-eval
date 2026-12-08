# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 Zuhal Karadavut

"""A SQLite file with three tables, written by the activities and read by the harness.

results:        one row per run and question. The first write wins: writing the same key again changes nothing.
calls:          one row per provider call that returned an answer, keyed by run, question, provider and attempt,
                with the process id of the worker that made it and the billed token cost of that attempt.
cached_answers: optional per-(run, question, provider) response cache written before returning from the activity,
                so a retry after a worker crash can reuse the response instead of billing the provider twice.
"""

import math
import os
import sqlite3
import threading
from contextlib import closing
from pathlib import Path

from resumable_eval.shared import Answer, Result, cost, provider

SCHEMA = """
CREATE TABLE IF NOT EXISTS results (
    run_id TEXT, question_id INTEGER, provider TEXT, attempt INTEGER,
    used_fallback INTEGER, sql TEXT, correct INTEGER, cost REAL, error TEXT,
    PRIMARY KEY (run_id, question_id)
);
CREATE TABLE IF NOT EXISTS calls (
    run_id TEXT, question_id INTEGER, provider TEXT, attempt INTEGER, worker INTEGER, cost REAL DEFAULT 0.0,
    PRIMARY KEY (run_id, question_id, provider, attempt)
);
CREATE TABLE IF NOT EXISTS cached_answers (
    run_id TEXT, question_id INTEGER, provider TEXT, attempt INTEGER,
    sql TEXT, correct INTEGER, prompt_tokens INTEGER, generated_tokens INTEGER,
    PRIMARY KEY (run_id, question_id, provider)
);
"""

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[Path] = set()
_REQUIRED_TABLES = frozenset({"results", "calls", "cached_answers"})


def _missing_tables(conn: sqlite3.Connection) -> bool:
    present = {
        str(name)
        for (name,) in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('results', 'calls', 'cached_answers')"
        )
    }
    return present != _REQUIRED_TABLES


def connect(path: str | Path) -> sqlite3.Connection:
    resolved = Path(path).resolve()
    with _INIT_LOCK:
        file_missing = not resolved.exists()
        conn = sqlite3.connect(resolved, timeout=30)
        # A path already seen can point at a new or emptied file. Schema creation still has to
        # run when the tables are not there; CREATE TABLE IF NOT EXISTS leaves existing rows.
        if file_missing or resolved not in _INITIALIZED or _missing_tables(conn):
            conn.execute("PRAGMA journal_mode=WAL")  # the harness can read while a worker writes
            conn.executescript(SCHEMA)
            _INITIALIZED.add(resolved)
        return conn


def save_result(path: str | Path, r: Result) -> None:
    with closing(connect(path)) as conn, conn:
        conn.execute(
            "INSERT INTO results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
            (r.run_id, r.question_id, r.provider, r.attempt, r.used_fallback, r.sql, r.correct, r.cost, r.error),
        )


def log_call(
    path: str | Path,
    run_id: str,
    question_id: int,
    provider_name: str,
    attempt: int,
    prompt_tokens: int = 0,
    generated_tokens: int = 0,
) -> None:
    call_cost = (
        cost(prompt_tokens, generated_tokens, provider(provider_name)) if prompt_tokens or generated_tokens else 0.0
    )
    with closing(connect(path)) as conn, conn:
        conn.execute(
            "INSERT INTO calls VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
            (run_id, question_id, provider_name, attempt, os.getpid(), call_cost),
        )


def get_cached_answer(path: str | Path, run_id: str, question_id: int, provider_name: str) -> Answer | None:
    with closing(connect(path)) as conn:
        row = conn.execute(
            "SELECT attempt, sql, correct, prompt_tokens, generated_tokens FROM cached_answers "
            "WHERE run_id = ? AND question_id = ? AND provider = ?",
            (run_id, question_id, provider_name),
        ).fetchone()
    if row is None:
        return None
    attempt, sql, correct, prompt_tokens, generated_tokens = row
    return Answer(
        question_id, provider_name, int(attempt), str(sql), bool(correct), int(prompt_tokens), int(generated_tokens)
    )


def save_cached_answer(path: str | Path, run_id: str, answer: Answer) -> None:
    with closing(connect(path)) as conn, conn:
        conn.execute(
            "INSERT INTO cached_answers VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
            (
                run_id,
                answer.question_id,
                answer.provider,
                answer.attempt,
                answer.sql,
                int(answer.correct),
                answer.prompt_tokens,
                answer.generated_tokens,
            ),
        )


def results(path: str | Path, run_id: str) -> list[Result]:
    with closing(connect(path)) as conn:
        rows = conn.execute("SELECT * FROM results WHERE run_id = ? ORDER BY question_id", (run_id,)).fetchall()
    return [
        Result(run, qid, prov, attempt, bool(fallback), sql, bool(correct), row_cost, error)
        for run, qid, prov, attempt, fallback, sql, correct, row_cost, error in rows
    ]


def calls(path: str | Path, run_id: str) -> list[tuple[int, str, int]]:
    """(question_id, provider, attempt) of every provider call that returned an answer."""
    with closing(connect(path)) as conn:
        rows = conn.execute(
            "SELECT question_id, provider, attempt FROM calls WHERE run_id = ? ORDER BY question_id, attempt",
            (run_id,),
        ).fetchall()
    return [(int(qid), str(prov), int(att)) for qid, prov, att in rows]


def billed_cost(path: str | Path, run_id: str) -> float:
    """Total dollars billed across every provider call in the ledger, retried attempts included."""
    with closing(connect(path)) as conn:
        rows = conn.execute(
            "SELECT cost FROM calls WHERE run_id = ? ORDER BY question_id, attempt", (run_id,)
        ).fetchall()
    return math.fsum(float(c) for (c,) in rows)


def workers(path: str | Path, run_id: str) -> set[int]:
    """Process ids of the workers whose provider calls returned an answer."""
    with closing(connect(path)) as conn:
        return {int(pid) for (pid,) in conn.execute("SELECT DISTINCT worker FROM calls WHERE run_id = ?", (run_id,))}


def count_results(path: str | Path, run_id: str) -> int:
    with closing(connect(path)) as conn:
        row = conn.execute("SELECT COUNT(*) FROM results WHERE run_id = ?", (run_id,)).fetchone()
    assert row is not None  # COUNT(*) always returns one row
    return int(row[0])
