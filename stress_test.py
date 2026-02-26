"""
Concurrent stress-testing utility for the Genie API client.

Sends N questions simultaneously (spread randomly over `time_frame_s` seconds)
and collects results, exercising exponential backoff and rate-limit handling.
"""
import asyncio
import random
import time
import pandas as pd
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from genie_client import GenieClient, GenieResult


async def _run_question(
    genie_client: "GenieClient",
    question: str,
    question_num: int,
    total: int,
    start_delay: float,
) -> "GenieResult":
    """Sleep for `start_delay` then send one question."""
    await asyncio.sleep(start_delay)
    print(f"[ASKING] Question {question_num}/{total}: {question}")
    loop = asyncio.get_event_loop()
    # Run sync GenieClient.ask() in thread pool to avoid blocking the event loop
    result = await loop.run_in_executor(None, genie_client.ask, question)
    print(f"[RECEIVED] Question {question_num}/{total}: status={result.status}")
    return result


async def _gather_questions(
    genie_client: "GenieClient",
    question_param: str,
    num_questions: int,
    time_frame_s: int,
) -> list:
    """Schedule all questions with random start offsets within [0, time_frame_s)."""
    delays = sorted(random.uniform(0, max(time_frame_s, 1)) for _ in range(num_questions))
    tasks = [
        _run_question(
            genie_client=genie_client,
            question=f"Test question {i + 1}: What is the top {i + 1} {question_param}?",
            question_num=i + 1,
            total=num_questions,
            start_delay=delay,
        )
        for i, delay in enumerate(delays)
    ]
    return await asyncio.gather(*tasks)


def stress_test_api_limit(
    genie_client: "GenieClient",
    question_param: str,
    num_questions: int = 10,
    time_frame_s: int = 30,
) -> pd.DataFrame:
    """
    Send `num_questions` concurrent Genie questions, spread randomly over
    `time_frame_s` seconds.  Returns a DataFrame with one row per question.

    Parameters
    ----------
    genie_client:
        A configured ``GenieClient`` instance.
    question_param:
        Topic inserted into the test questions, e.g. ``"account"`` produces
        ``"What is the top 1 account?"``.
    num_questions:
        How many questions to send in total.
    time_frame_s:
        Spread questions randomly across this many seconds (≥ 1).

    Returns
    -------
    pandas.DataFrame with columns:
        question, status, elapsed_s, answer, attempts, conversation_id
    """
    try:
        loop = asyncio.get_event_loop()
        if loop.is_running():
            # Databricks / Jupyter notebook already has a running loop;
            # use nest_asyncio if available, otherwise create a new loop.
            try:
                import nest_asyncio
                nest_asyncio.apply()
                results = loop.run_until_complete(
                    _gather_questions(genie_client, question_param, num_questions, time_frame_s)
                )
            except ImportError:
                # Fall back: run in a new thread with its own event loop
                import concurrent.futures
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                    future = pool.submit(
                        asyncio.run,
                        _gather_questions(genie_client, question_param, num_questions, time_frame_s),
                    )
                    results = future.result()
        else:
            results = loop.run_until_complete(
                _gather_questions(genie_client, question_param, num_questions, time_frame_s)
            )
    except RuntimeError:
        results = asyncio.run(
            _gather_questions(genie_client, question_param, num_questions, time_frame_s)
        )

    return pd.DataFrame(
        [
            {
                "question": r.question,
                "status": r.status,
                "elapsed_s": round(r.elapsed_s, 2),
                "answer": r.answer,
                "attempts": r.attempts,
                "conversation_id": r.conversation_id,
                "message_id": r.message_id,
                "error": r.error,
            }
            for r in results
        ]
    )
