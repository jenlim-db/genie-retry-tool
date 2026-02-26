"""
Genie Retry Server — FastMCP server deployed as a Databricks App.

Acts as a smart proxy/queue for the Databricks Genie API:
  - Accepts requests at any rate from multiple callers / Claude Code instances
  - Queues them per Genie space and dispatches at ≤ qpm requests/minute
  - Falls back to exponential backoff if 429s still occur
  - Returns results when Genie responds

Callers connect via SSE transport (MCP).  Add to ~/.claude/settings.json:

    {
      "mcpServers": {
        "genie-retry": {
          "type": "sse",
          "url": "https://<your-app>.databricksapps.com/sse",
          "headers": { "Authorization": "Bearer <your-token>" }
        }
      }
    }
"""
import os
import asyncio
import logging

from mcp.server.fastmcp import FastMCP

from rate_limiter import GenieRateLimiter
from genie_client import GenieClient
from config import TIMING_CONFIGS
from stress_test import _gather_questions

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Server setup
# ---------------------------------------------------------------------------

mcp = FastMCP("genie-retry-server")

# One rate limiter per (space_id, qpm) pair — created lazily on first use.
# Key: space_id  →  GenieRateLimiter
_limiters: dict[str, GenieRateLimiter] = {}
_limiters_lock = asyncio.Lock()


def _get_limiter(space_id: str, qpm: int) -> GenieRateLimiter:
    """Return (or create) the rate limiter for a given space."""
    if space_id not in _limiters:
        _limiters[space_id] = GenieRateLimiter(qpm=qpm)
        logger.info("Created rate limiter for space %s at %d QPM", space_id, qpm)
    return _limiters[space_id]


# ---------------------------------------------------------------------------
# MCP Tools
# ---------------------------------------------------------------------------

@mcp.tool()
async def ask_genie(
    space_id: str,
    question: str,
    host: str,
    token: str,
    config_name: str = "default",
    qpm: int = 5,
) -> dict:
    """
    Ask a Genie question.

    Automatically queues and rate-limits requests to avoid HTTP 429 errors.
    Falls back to exponential backoff if rate limits are still hit.

    Parameters
    ----------
    space_id:   Genie space ID (e.g. "01f0a5dcee7a1eaa9e1b71b271def99c")
    question:   Natural-language question to send to Genie
    host:       Databricks workspace URL (e.g. "https://adb-xxx.azuredatabricks.net")
    token:      Databricks personal access token
    config_name: Timing profile — "default" | "early_backoff" | "early_timeout"
    qpm:        Max queries per minute to dispatch to this space (default 5)

    Returns
    -------
    dict with keys: status, answer, elapsed_s, attempts, conversation_id, space_id
    """
    timing_config = TIMING_CONFIGS.get(config_name, TIMING_CONFIGS["default"])
    client = GenieClient(
        space_id=space_id,
        host=host,
        token=token,
        timing_config=timing_config,
    )

    limiter = _get_limiter(space_id, qpm)

    logger.info(
        "ask_genie: space=%s queueDepth=%d", space_id, limiter.queue_depth
    )

    result = await limiter.submit(client.ask, question)

    return {
        "space_id": space_id,
        "status": result.status,
        "answer": result.answer,
        "elapsed_s": round(result.elapsed_s, 2),
        "attempts": result.attempts,
        "conversation_id": result.conversation_id,
        "message_id": result.message_id,
        "error": result.error,
    }


@mcp.tool()
async def stress_test_genie(
    space_id: str,
    question_param: str,
    host: str,
    token: str,
    num_questions: int = 10,
    time_frame_s: int = 30,
    qpm: int = 5,
) -> dict:
    """
    Send N concurrent Genie questions through the rate limiter.

    Demonstrates that callers can fire questions at any rate while the
    server transparently caps dispatch to ≤ qpm/minute — no 429s reach callers.

    Parameters
    ----------
    space_id:       Genie space ID
    question_param: Topic for test questions (e.g. "account" → "What is the top N account?")
    host:           Databricks workspace URL
    token:          Databricks personal access token
    num_questions:  Total questions to send (default 10)
    time_frame_s:   Spread questions over this many seconds (default 30)
    qpm:            Max queries per minute (default 5)

    Returns
    -------
    dict with keys: total, completed, timeout, failed, results (list of dicts)
    """
    client = GenieClient(space_id=space_id, host=host, token=token)
    limiter = _get_limiter(space_id, qpm)

    async def rate_limited_ask(question: str):
        return await limiter.submit(client.ask, question)

    # Build questions and stagger them over time_frame_s
    import random
    delays = sorted(random.uniform(0, max(time_frame_s, 1)) for _ in range(num_questions))
    questions = [
        f"Test question {i + 1}: What is the top {i + 1} {question_param}?"
        for i in range(num_questions)
    ]

    async def run_one(question, delay):
        await asyncio.sleep(delay)
        logger.info("[ASKING] %s", question)
        result = await rate_limited_ask(question)
        logger.info("[RECEIVED] status=%s", result.status)
        return result

    results = await asyncio.gather(
        *[run_one(q, d) for q, d in zip(questions, delays)]
    )

    rows = [
        {
            "question": r.question,
            "status": r.status,
            "elapsed_s": round(r.elapsed_s, 2),
            "attempts": r.attempts,
            "answer": str(r.answer)[:200] if r.answer else None,
        }
        for r in results
    ]

    status_counts = {}
    for r in results:
        status_counts[r.status] = status_counts.get(r.status, 0) + 1

    return {
        "total": len(results),
        "completed": status_counts.get("COMPLETED", 0),
        "timeout": status_counts.get("TIMEOUT", 0),
        "failed": status_counts.get("FAILED", 0) + status_counts.get("ERROR", 0),
        "results": rows,
    }


@mcp.tool()
def list_timing_configs() -> dict:
    """
    List all available timing configurations and their parameters.

    Returns a dict mapping config_name → parameter dict so callers can
    choose the right profile for their use case.
    """
    return {
        name: {**cfg, "_description": _config_descriptions().get(name, "")}
        for name, cfg in TIMING_CONFIGS.items()
    }


def _config_descriptions() -> dict:
    return {
        "default": "Standard production settings — 7s poll interval, 10-min timeout, backoff after 2 min",
        "early_backoff": "2s initial poll, backs off after 5s — good for low-latency testing",
        "early_timeout": "2s initial poll, 5s timeout — use to quickly surface slow responses",
    }


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    port = int(os.getenv("DATABRICKS_APP_PORT", os.getenv("PORT", 8000)))
    logger.info("Starting genie-retry-server on port %d (SSE transport)", port)
    mcp.run(transport="sse", host="0.0.0.0", port=port)
