# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 Zuhal Karadavut

"""The activities: the steps of a run that touch the outside world.

ask_provider plays the model provider. It returns the answer recorded in the benchmark,
or fails on purpose, as planned by the seed. No model and no API is called.
ask_batch asks one provider several questions in one long call and reports its progress by heartbeat.
save_result writes one result row. Running it twice for the same question changes nothing.
"""

import json
import os
import time
from datetime import timedelta
from functools import cache
from pathlib import Path
from typing import Any

from temporalio import activity
from temporalio.exceptions import ApplicationError

from resumable_eval import store
from resumable_eval.faults import planned_fault, planned_latency
from resumable_eval.shared import Answer, Batch, Question, Result

DATA_DIR = Path(__file__).resolve().parent.parent / "data"


@cache
def _recorded_answer_rows(provider: str) -> dict[int, dict[str, Any]]:
    rows: list[dict[str, Any]] = json.loads((DATA_DIR / f"{provider}.json").read_text(encoding="utf-8"))
    return {int(row["question_id"]): row for row in rows}


def recorded_answers(provider: str) -> dict[int, dict[str, Any]]:
    """Copies of the recorded rows. The cache keeps the originals, so a caller cannot edit them."""
    return {question_id: dict(row) for question_id, row in _recorded_answer_rows(provider).items()}


class Activities:
    def __init__(self, db_path: str, exit_after_answer: int | None = None) -> None:
        self.db_path = db_path
        self.exit_after_answer = exit_after_answer  # used by tests to kill the worker at the worst moment

    @activity.defn
    def ask_provider(self, q: Question) -> Answer:
        if q.cache_answers:
            cached = store.get_cached_answer(self.db_path, q.run_id, q.question_id, q.provider)
            if cached is not None:
                return cached
        info = activity.info()
        attempt = info.attempt
        time.sleep(planned_latency(q.seed, q.provider, q.question_id, attempt, q.faults))
        fault = planned_fault(q.seed, q.provider, q.question_id, attempt, q.faults)
        if fault == "hang":
            # Sleep past the call timeout. Temporal gives up on this attempt and retries it.
            timeout = info.start_to_close_timeout or timedelta(seconds=1)
            time.sleep(timeout.total_seconds() + 0.5)
        if fault == "rate limit":
            # Like an HTTP 429 with a Retry-After header. Temporal waits that long before the next attempt.
            raise ApplicationError(
                f"{q.provider} rate limit on question {q.question_id}, retry after {q.faults.retry_after_seconds} s",
                type="RateLimited",
                next_retry_delay=timedelta(seconds=q.faults.retry_after_seconds),
            )
        if fault:
            raise ApplicationError(
                f"{q.provider} {fault} on question {q.question_id}, attempt {attempt}", type="ProviderError"
            )
        return self.answer(q.run_id, q.question_id, q.provider, attempt, cache_answers=q.cache_answers)

    @activity.defn
    def ask_batch(self, batch: Batch) -> list[Answer | None]:
        """Ask one provider several questions in one long call. None for a question whose call failed.

        After each question it sends a heartbeat with the answers so far. If the worker dies, the
        server notices when the heartbeats stop (the heartbeat timeout), and the next attempt starts
        after the last answer that reached the server, not at the start of the batch.
        """
        info = activity.info()
        details: list[Any] = list(info.heartbeat_details[0]) if info.heartbeat_details else []
        answers: list[Answer | None] = [Answer(**a) if a else None for a in details]
        for question_id in batch.question_ids[len(answers) :]:
            if batch.cache_answers:
                cached = store.get_cached_answer(self.db_path, batch.run_id, question_id, batch.provider)
                if cached is not None:
                    answers.append(cached)
                    activity.heartbeat(answers)
                    continue
            time.sleep(batch.seconds_per_question)  # a slow call
            if planned_fault(batch.seed, batch.provider, question_id, 1, batch.faults):
                # One try per question in a batch: a call that fails or would hang is left to the workflow,
                # which asks that question again on its own, with retries and the fallback.
                answers.append(None)
            else:
                answers.append(
                    self.answer(
                        batch.run_id, question_id, batch.provider, info.attempt, cache_answers=batch.cache_answers
                    )
                )
            activity.heartbeat(answers)
        return answers

    def answer(
        self, run_id: str, question_id: int, provider: str, attempt: int, *, cache_answers: bool = False
    ) -> Answer:
        """The recorded answer, after writing the call to the ledger (and optional response cache)."""
        row = recorded_answers(provider)[question_id]
        built = Answer(
            question_id=question_id,
            provider=provider,
            attempt=attempt,
            sql=str(row["sql"]),
            correct=bool(row["correct"]),
            prompt_tokens=int(row["prompt_tokens"]),
            generated_tokens=int(row["generated_tokens"]),
        )
        store.log_call(
            self.db_path,
            run_id,
            question_id,
            provider,
            attempt,
            prompt_tokens=built.prompt_tokens,
            generated_tokens=built.generated_tokens,
        )
        if cache_answers:
            store.save_cached_answer(self.db_path, run_id, built)
        if question_id == self.exit_after_answer:
            os._exit(1)  # the answer exists, but the worker dies before it can tell Temporal
        return built

    @activity.defn
    def save_result(self, result: Result) -> None:
        store.save_result(self.db_path, result)
