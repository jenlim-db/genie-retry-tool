"""
Per-space token bucket rate limiter with an asyncio request queue.

Callers submit requests at any rate; the worker drains the queue at
≤ `qpm` requests per minute, providing proactive rate control before
requests ever reach the Genie API.
"""
import asyncio
import time
import logging
from typing import Any, Callable

logger = logging.getLogger(__name__)


class _TokenBucket:
    """
    Leaky token bucket.

    Starts full (capacity = qpm tokens). Tokens refill at `rate` tokens/second.
    Each `acquire()` consumes one token, sleeping until one is available.
    """

    def __init__(self, rate: float, capacity: int):
        self._rate = rate            # tokens per second
        self._capacity = capacity
        self._tokens = float(capacity)   # start full to allow initial burst
        self._last_refill = time.monotonic()

    async def acquire(self) -> None:
        while True:
            now = time.monotonic()
            elapsed = now - self._last_refill
            self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
            self._last_refill = now

            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return

            # Sleep until one token is available
            wait = (1.0 - self._tokens) / self._rate
            logger.debug("Token bucket: waiting %.2fs for next token", wait)
            await asyncio.sleep(wait)


class GenieRateLimiter:
    """
    Per-space token bucket + FIFO request queue.

    Usage::

        limiter = GenieRateLimiter(qpm=5)
        result = await limiter.submit(genie_client.ask, "What is revenue?")

    Callers ``await submit(fn, *args)`` and block until Genie returns.
    The underlying worker dispatches at most `qpm` requests per minute.
    If `fn` is a regular (sync) function it is run in the default thread
    pool executor so the event loop is never blocked.
    """

    def __init__(self, qpm: int = 5):
        self.qpm = qpm
        self._bucket = _TokenBucket(rate=qpm / 60.0, capacity=qpm)
        self._queue: asyncio.Queue | None = None
        self._worker_task: asyncio.Task | None = None

    # ------------------------------------------------------------------
    # Internal lifecycle
    # ------------------------------------------------------------------

    def _ensure_started(self) -> None:
        """Lazily create the queue and start the worker coroutine."""
        if self._queue is None:
            self._queue = asyncio.Queue()
            self._worker_task = asyncio.get_event_loop().create_task(self._worker())

    async def _worker(self) -> None:
        loop = asyncio.get_event_loop()
        while True:
            fn, args, future = await self._queue.get()
            try:
                # Wait until the token bucket allows a new request
                await self._bucket.acquire()
                logger.debug("Dispatching queued request (qpm=%d)", self.qpm)

                if asyncio.iscoroutinefunction(fn):
                    result = await fn(*args)
                else:
                    # Run sync function in thread pool to avoid blocking the loop
                    result = await loop.run_in_executor(None, fn, *args)

                if not future.done():
                    future.set_result(result)
            except Exception as exc:
                if not future.done():
                    future.set_exception(exc)
            finally:
                self._queue.task_done()

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    async def submit(self, fn: Callable, *args: Any) -> Any:
        """
        Enqueue a request and await its result.

        Parameters
        ----------
        fn:
            Callable to invoke (sync or async).  Typically
            ``genie_client.ask``.
        *args:
            Positional arguments forwarded to ``fn``.

        Returns
        -------
        Whatever ``fn(*args)`` returns.
        """
        self._ensure_started()
        loop = asyncio.get_event_loop()
        future: asyncio.Future = loop.create_future()
        await self._queue.put((fn, args, future))

        queue_depth = self._queue.qsize()
        if queue_depth > 0:
            logger.info("Request queued (depth=%d)", queue_depth)

        return await future

    @property
    def queue_depth(self) -> int:
        """Number of requests currently waiting in the queue."""
        return self._queue.qsize() if self._queue else 0
