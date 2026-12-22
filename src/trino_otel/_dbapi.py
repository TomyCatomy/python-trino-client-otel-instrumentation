"""Trino-specific subclasses of the generic DB-API instrumentation."""

from __future__ import annotations

import functools
from typing import Any

from opentelemetry import context, trace
from opentelemetry.instrumentation.dbapi import (
    CursorTracer,
    DatabaseApiIntegration,
    TracedConnectionProxy,
    TracedCursorProxy,
)
from opentelemetry.instrumentation.utils import is_instrumentation_enabled

from trino_otel._attributes import (
    DB_NAMESPACE,
    QUERY_ID,
    error_attributes,
    stats_attributes,
)
from trino_otel._fetch import end_fetch, trace_fetch


class TrinoIntegration(DatabaseApiIntegration):
    def __init__(
        self,
        *args: Any,
        capture_statement: bool = True,
        capture_fetch: bool = True,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.capture_statement = capture_statement
        self.capture_fetch = capture_fetch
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
    _self_db_api_integration: TrinoIntegration

    def cursor(self, *args: Any, **kwargs: Any):
        return _TracedCursor(
            self.__wrapped__.cursor(*args, **kwargs), self._self_db_api_integration
        )


class _TracedCursor(TracedCursorProxy):
    def __init__(self, cursor, integration: TrinoIntegration) -> None:
        super().__init__(cursor, integration)
        # The base class has no hook for choosing the tracer, so replace it.
        self._self_cursor_tracer = _TrinoCursorTracer(integration)

    # Trino's execute methods return the cursor. Return this proxy instead, so
    # that cursor.execute(...).close() is still traced.
    def execute(self, *args: Any, **kwargs: Any):
        result = super().execute(*args, **kwargs)
        return self if result is self.__wrapped__ else result

    def executemany(self, *args: Any, **kwargs: Any):
        result = super().executemany(*args, **kwargs)
        return self if result is self.__wrapped__ else result

    def cancel(self) -> None:
        try:
            self.__wrapped__.cancel()
        finally:
            end_fetch(self.__wrapped__)

    def close(self) -> None:
        try:
            self.__wrapped__.close()
        finally:
            end_fetch(self.__wrapped__)

    def __exit__(self, *args: Any) -> None:
        try:
            self.__wrapped__.__exit__(*args)
        finally:
            end_fetch(self.__wrapped__)


class _TrinoCursorTracer(CursorTracer):
    _db_api_integration: TrinoIntegration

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
            end_fetch(cursor)  # executing again discards the previous results
            previous_query_id = cursor.query_id
            error = None
            try:
                result = query_method(*run_args, **run_kwargs)
            except Exception as exc:
                error = exc
                raise
            finally:
                if span.is_recording():
                    span.set_attributes(_query_attributes(cursor, previous_query_id, error))
            if span.is_recording() and self._db_api_integration.capture_fetch:
                self._trace_fetch(cursor)
            return result

        return super().traced_execution(cursor, run, *args, **kwargs)

    def _trace_fetch(self, cursor) -> None:
        integration = self._db_api_integration
        attributes = {QUERY_ID: cursor.query_id, DB_NAMESPACE: integration.namespace}
        trace_fetch(
            cursor,
            integration._tracer,
            context.get_current(),
            {key: value for key, value in attributes.items() if value},
        )


def _query_attributes(cursor, previous_query_id, error) -> dict[str, Any]:
    attributes = error_attributes(error)
    # A cursor keeps its last query, so if this call failed before submitting
    # anything, cursor.query_id still belongs to the previous one.
    is_new_query = cursor.query_id is not None and cursor.query_id != previous_query_id
    query_id = getattr(error, "query_id", None) or (cursor.query_id if is_new_query else None)
    if query_id:
        attributes[QUERY_ID] = query_id
    if is_new_query:
        attributes.update(stats_attributes(cursor.stats))
    return attributes
