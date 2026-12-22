"""Traces reading a query's results, which happens after ``execute()`` returns."""

from __future__ import annotations

import time
from collections.abc import Iterator
from typing import Any

from opentelemetry.context import Context
from opentelemetry.trace import Span, Status, StatusCode, Tracer

from trino_otel._attributes import (
    FETCH_EXHAUSTED,
    FETCH_ROWS,
    FETCH_WAIT,
    error_attributes,
    stats_attributes,
)


class FetchIterator:
    """Wraps a cursor's row iterator in one span.

    The span starts at the first read and ends at the last one, however long the
    cursor stays open afterwards. Time the caller spends between reads is part of
    the span but not of ``trino.fetch.wait_ms``.
    """

    def __init__(
        self,
        rows: Iterator[Any],
        query: Any,
        tracer: Tracer,
        context: Context,
        attributes: dict[str, Any],
    ) -> None:
        self._span: Span | None = None
        self._done = False
        self._rows = rows
        self._query = query
        self._tracer = tracer
        self._context = context
        self._attributes = attributes
        self._count = 0
        self._wait_ns = 0
        self._started_at = 0  # wall clock, for the span
        self._started = 0  # monotonic, like _last_read
        self._last_read = 0

    def __iter__(self) -> FetchIterator:
        return self

    def __next__(self) -> Any:
        if self._done:
            return next(self._rows)

        before = time.perf_counter_ns()
        if self._span is None:
            self._started_at = time.time_ns()
            self._started = self._last_read = before
            self._span = self._tracer.start_span(
                "fetch",
                context=self._context,
                attributes=self._attributes,
                start_time=self._started_at,
            )
        try:
            row = next(self._rows)
        except StopIteration:
            self._add_wait(before)
            self.end(exhausted=True)
            raise
        except Exception as exc:
            self._add_wait(before)
            self.end(error=exc)
            raise
        self._add_wait(before)
        self._count += 1
        return row

    def __del__(self) -> None:
        # The cursor was dropped without being read to the end or closed.
        self.end()

    def _add_wait(self, before: int) -> None:
        self._last_read = time.perf_counter_ns()
        self._wait_ns += self._last_read - before

    def end(self, exhausted: bool = False, error: Exception | None = None) -> None:
        """End the span. Does nothing if it has ended or nothing was read."""
        if self._done:
            return
        self._done = True
        span = self._span
        if span is None:
            return
        span.set_attributes(
            {
                FETCH_ROWS: self._count,
                FETCH_WAIT: self._wait_ns / 1e6,
                FETCH_EXHAUSTED: exhausted,
                **stats_attributes(self._query.stats),
                **error_attributes(error),
            }
        )
        if error is not None:
            span.record_exception(error)
            span.set_status(Status(StatusCode.ERROR, f"{type(error).__name__}: {error}"))
        span.end(end_time=self._started_at + self._last_read - self._started)


def trace_fetch(cursor: Any, tracer: Tracer, context: Context, attributes: dict[str, Any]) -> None:
    """Trace reads of the query that ``cursor`` just executed.

    These are private attributes of Trino's cursor. If a release renames them,
    fetch spans disappear but queries keep working.
    """
    query = getattr(cursor, "_query", None)
    rows = getattr(cursor, "_iterator", None)
    if query is None or rows is None:
        return
    # Nothing is left to wait for if every row has already arrived, as with DML.
    # Spooled results are the exception: their rows are a lazy download.
    if query.finished and isinstance(getattr(query.result, "rows", None), list):
        return
    cursor._iterator = FetchIterator(rows, query, tracer, context, attributes)


def end_fetch(cursor: Any) -> None:
    """End the span of the cursor's current results, if there is one."""
    rows = getattr(cursor, "_iterator", None)
    if isinstance(rows, FetchIterator):
        rows.end()
