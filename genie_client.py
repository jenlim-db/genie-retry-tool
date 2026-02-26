"""
GenieClient: robust Genie API client with exponential backoff, polling, and MLflow tracing.

Genie REST API endpoints used:
  POST /api/2.0/genie/spaces/{space_id}/start-conversation
  GET  /api/2.0/genie/spaces/{space_id}/conversations/{conv_id}/messages/{msg_id}
"""
import time
import random
import logging
from dataclasses import dataclass, field
from typing import Optional, Any

import requests
import pandas as pd

try:
    import mlflow
    _MLFLOW_AVAILABLE = True
except ImportError:
    _MLFLOW_AVAILABLE = False

from config import DEFAULT_TIMING_CONFIG

logger = logging.getLogger(__name__)


@dataclass
class GenieResult:
    """Represents the outcome of a single Genie question."""
    question: str
    status: str          # COMPLETED | TIMEOUT | FAILED | CANCELLED | ERROR
    answer: Optional[Any]
    elapsed_s: float
    attempts: int        # Number of 429 retries on the initial request
    conversation_id: Optional[str] = None
    message_id: Optional[str] = None
    error: Optional[str] = None


class GenieClient:
    """
    Sends questions to the Databricks Genie API with:
    - Exponential backoff + jitter on HTTP 429 (defensive retry)
    - Configurable polling until the response is ready or timeout
    - Optional MLflow tracing of every request
    """

    def __init__(
        self,
        space_id: str,
        host: str,
        token: str,
        timing_config: Optional[dict] = None,
    ):
        self.space_id = space_id
        self.host = host.rstrip("/")
        self.token = token
        self.timing_config = timing_config or DEFAULT_TIMING_CONFIG
        self._traces: list = []
        print(f"[DEBUG] Using GenieClient timing_config: {self.timing_config}")

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _headers(self) -> dict:
        return {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
        }

    def _start_conversation(self, question: str) -> dict:
        url = f"{self.host}/api/2.0/genie/spaces/{self.space_id}/start-conversation"
        resp = requests.post(url, json={"content": question}, headers=self._headers(), timeout=30)
        resp.raise_for_status()
        return resp.json()

    def _get_message(self, conv_id: str, msg_id: str) -> requests.Response:
        url = (
            f"{self.host}/api/2.0/genie/spaces/{self.space_id}"
            f"/conversations/{conv_id}/messages/{msg_id}"
        )
        return requests.get(url, headers=self._headers(), timeout=30)

    def _extract_answer(self, data: dict) -> Optional[Any]:
        """Pull the human-readable answer out of a completed Genie response."""
        attachments = data.get("attachments", [])
        for att in attachments:
            if "text" in att:
                return att["text"].get("content", "")
        # Fallback: tabular result
        try:
            return (
                data["query_result"]["statement_response"]["result"]["data_array"]
            )
        except (KeyError, TypeError):
            return None

    def _record_trace(self) -> None:
        """Append the most recent MLflow trace to our history."""
        if not _MLFLOW_AVAILABLE:
            return
        try:
            trace = mlflow.get_last_active_trace()
            if trace:
                self._traces.append(trace)
        except Exception:
            pass

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    def ask(self, question: str) -> GenieResult:
        """
        Submit a question to Genie and poll until a result arrives.

        Retries on HTTP 429 with exponential backoff + jitter (both on the
        initial POST and while polling). Returns a GenieResult with status
        COMPLETED, TIMEOUT, FAILED, CANCELLED, or ERROR.
        """
        cfg = self.timing_config
        base_delay: float = cfg["base_delay"]
        max_delay: float = cfg["max_delay"]
        jitter: float = cfg["jitter"]
        initial_poll_interval: float = cfg["initial_poll_interval"]
        max_poll_wait: float = cfg["max_poll_wait"]
        poll_backoff_after: float = cfg["poll_backoff_after"]

        start_time = time.monotonic()

        def _span_context():
            if _MLFLOW_AVAILABLE:
                return mlflow.start_span(name="genie_ask")
            # Dummy context manager when MLflow is unavailable
            from contextlib import nullcontext
            return nullcontext()

        with _span_context() as span:
            if span is not None and _MLFLOW_AVAILABLE:
                try:
                    span.set_inputs({"question": question, "space_id": self.space_id})
                except Exception:
                    pass

            # ----------------------------------------------------------
            # Step 1: Start conversation (retry on 429)
            # ----------------------------------------------------------
            attempt = 0
            conv_id: Optional[str] = None
            msg_id: Optional[str] = None

            while True:
                try:
                    data = self._start_conversation(question)
                    conv_id = data.get("conversation_id")
                    msg_id = data.get("message_id")
                    break
                except requests.HTTPError as exc:
                    if exc.response is not None and exc.response.status_code == 429:
                        delay = min(
                            base_delay * (2 ** attempt) + random.uniform(0, jitter),
                            max_delay,
                        )
                        logger.debug("429 on start-conversation, retrying in %.1fs", delay)
                        time.sleep(delay)
                        attempt += 1
                    else:
                        elapsed = time.monotonic() - start_time
                        self._record_trace()
                        return GenieResult(
                            question=question,
                            status="ERROR",
                            answer=None,
                            elapsed_s=elapsed,
                            attempts=attempt,
                            error=str(exc),
                        )
                except Exception as exc:
                    elapsed = time.monotonic() - start_time
                    self._record_trace()
                    return GenieResult(
                        question=question,
                        status="ERROR",
                        answer=None,
                        elapsed_s=elapsed,
                        attempts=attempt,
                        error=str(exc),
                    )

            # ----------------------------------------------------------
            # Step 2: Poll until complete / timeout
            # ----------------------------------------------------------
            poll_start = time.monotonic()
            poll_interval = initial_poll_interval
            poll_attempt = 0

            while True:
                poll_elapsed = time.monotonic() - poll_start

                if poll_elapsed >= max_poll_wait:
                    elapsed = time.monotonic() - start_time
                    if span is not None and _MLFLOW_AVAILABLE:
                        try:
                            span.set_outputs({"status": "TIMEOUT", "elapsed_s": elapsed})
                        except Exception:
                            pass
                    self._record_trace()
                    return GenieResult(
                        question=question,
                        status="TIMEOUT",
                        answer=None,
                        elapsed_s=elapsed,
                        attempts=attempt,
                        conversation_id=conv_id,
                        message_id=msg_id,
                    )

                resp = self._get_message(conv_id, msg_id)

                if resp.status_code == 429:
                    delay = min(
                        base_delay * (2 ** poll_attempt) + random.uniform(0, jitter),
                        max_delay,
                    )
                    logger.debug("429 while polling, retrying in %.1fs", delay)
                    time.sleep(delay)
                    poll_attempt += 1
                    continue

                try:
                    resp.raise_for_status()
                except requests.HTTPError as exc:
                    elapsed = time.monotonic() - start_time
                    self._record_trace()
                    return GenieResult(
                        question=question,
                        status="ERROR",
                        answer=None,
                        elapsed_s=elapsed,
                        attempts=attempt,
                        conversation_id=conv_id,
                        message_id=msg_id,
                        error=str(exc),
                    )

                msg_data = resp.json()
                status = msg_data.get("status", "")

                if status == "COMPLETED":
                    answer = self._extract_answer(msg_data)
                    elapsed = time.monotonic() - start_time
                    if span is not None and _MLFLOW_AVAILABLE:
                        try:
                            span.set_outputs({"status": "COMPLETED", "elapsed_s": elapsed})
                        except Exception:
                            pass
                    self._record_trace()
                    return GenieResult(
                        question=question,
                        status="COMPLETED",
                        answer=answer,
                        elapsed_s=elapsed,
                        attempts=attempt,
                        conversation_id=conv_id,
                        message_id=msg_id,
                    )

                if status in ("FAILED", "CANCELLED"):
                    elapsed = time.monotonic() - start_time
                    if span is not None and _MLFLOW_AVAILABLE:
                        try:
                            span.set_outputs({"status": status, "elapsed_s": elapsed})
                        except Exception:
                            pass
                    self._record_trace()
                    return GenieResult(
                        question=question,
                        status=status,
                        answer=None,
                        elapsed_s=elapsed,
                        attempts=attempt,
                        conversation_id=conv_id,
                        message_id=msg_id,
                    )

                # Still executing — wait then poll again
                if poll_elapsed > poll_backoff_after:
                    # Gradually increase poll interval to reduce load
                    poll_interval = min(poll_interval * 1.5, max_delay)

                time.sleep(poll_interval)

    def get_trace_df(self) -> pd.DataFrame:
        """Return a DataFrame summarising all MLflow traces recorded by this client."""
        if not self._traces:
            return pd.DataFrame()

        rows = []
        for trace in self._traces:
            try:
                info = trace.info
                rows.append({
                    "trace_id": info.trace_id,
                    "request_id": getattr(info, "request_id", None),
                    "start_time_ms": getattr(info, "timestamp_ms", None),
                    "execution_time_ms": getattr(info, "execution_duration", None),
                    "status": getattr(info, "status", None),
                })
            except Exception:
                rows.append({"trace_id": str(trace)})

        return pd.DataFrame(rows)
