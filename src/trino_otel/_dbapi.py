"""Trino-specific subclasses of the generic DB-API instrumentation."""

from __future__ import annotations

import functools
from typing import Any

from opentelemetry import trace
from opentelemetry.instrumentation.dbapi import (
    CursorTracer,
    DatabaseApiIntegration,
    TracedConnectionProxy,
    TracedCursorProxy,
)
from opentelemetry.instrumentation.utils import is_instrumentation_enabled

DB_NAMESPACE = "db.namespace"
TRINO_QUERY_ID = "trino.query_id"
TRINO_ERROR_NAME = "trino.error_name"

# Keys of the ``stats`` object in Trino's client protocol.
_STATS_ATTRIBUTES = {
    "queuedTimeMillis": "trino.stats.queued_time_ms",
    "elapsedTimeMillis": "trino.stats.elapsed_time_ms",
    "cpuTimeMillis": "trino.stats.cpu_time_ms",
    "processedRows": "trino.stats.processed_rows",
    "processedBytes": "trino.stats.processed_bytes",
    "peakMemoryBytes": "trino.stats.peak_memory_bytes",
}


class TrinoIntegration(DatabaseApiIntegration):
    def __init__(self, *args: Any, capture_statement: bool = True, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.capture_statement = capture_statement
        self.namespace = ""

    def wrapped_connection(self, connect_method, args, kwargs):
        connection = connect_method(*args, **kwargs)
        self.get_connection_attributes(connection)
        return _TracedConnection(connection, self)

    def get_connection_attributes(self, connection) -> None:
        super().get_connection_attributes(connection)
        # Semantic conventions join namespace parts from broadest to narrowest with "|".
        self.namespace = "|".join(filter(None, (connection.catalog, connection.schema)))
        if self.namespace:
            self.span_attributes[DB_NAMESPACE] = self.namespace


class _TracedConnection(TracedConnectionProxy):
    def cursor(self, *args: Any, **kwargs: Any):
        return _TracedCursor(
            self.__wrapped__.cursor(*args, **kwargs), self._self_db_api_integration
        )


class _TracedCursor(TracedCursorProxy):
    def __init__(self, cursor, integration: TrinoIntegration) -> None:
        super().__init__(cursor, integration)
        # The base class has no hook for choosing the tracer, so replace it.
        self._self_cursor_tracer = _TrinoCursorTracer(integration)


class _TrinoCursorTracer(CursorTracer):
    def get_statement(self, cursor, args):
        if not self._db_api_integration.capture_statement:
            return None  # the base class then leaves the attribute out
        return super().get_statement(cursor, args)

    def _get_metric_attributes(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        # Keep the namespace on metrics the same as on spans.
        attributes = super()._get_metric_attributes(*args, **kwargs)
        if self._db_api_integration.namespace:
            attributes[DB_NAMESPACE] = self._db_api_integration.namespace
        return attributes

    def traced_execution(self, cursor, query_method, *args: Any, **kwargs: Any):
        if not is_instrumentation_enabled():
            return query_method(*args, **kwargs)

        # wraps() matters: the base class checks the name to detect executemany.
        @functools.wraps(query_method)
        def run(*run_args: Any, **run_kwargs: Any):
            # The base class calls this with the query span as the current span.
            span = trace.get_current_span()
            previous_query_id = cursor.query_id
            error = None
            try:
                return query_method(*run_args, **run_kwargs)
            except Exception as exc:
                error = exc
                raise
            finally:
                if span.is_recording():
                    span.set_attributes(_query_attributes(cursor, previous_query_id, error))

        return super().traced_execution(cursor, run, *args, **kwargs)


def _query_attributes(cursor, previous_query_id, error) -> dict[str, Any]:
    attributes: dict[str, Any] = {}
    error_name = getattr(error, "error_name", None)
    if error_name:
        attributes[TRINO_ERROR_NAME] = error_name

    # A cursor keeps its last query, so if this call failed before submitting
    # anything, cursor.query_id still belongs to the previous one.
    is_new_query = cursor.query_id is not None and cursor.query_id != previous_query_id
    query_id = getattr(error, "query_id", None) or (cursor.query_id if is_new_query else None)
    if query_id:
        attributes[TRINO_QUERY_ID] = query_id

    # execute() returns once the first rows arrive. Stats are still moving then,
    # so only record them if the query is already done.
    stats = (cursor.stats or {}) if is_new_query else {}
    if stats.get("state") == "FINISHED":
        for key, name in _STATS_ATTRIBUTES.items():
            if stats.get(key) is not None:
                attributes[name] = stats[key]
    return attributes
