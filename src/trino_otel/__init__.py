"""OpenTelemetry instrumentation for the Trino Python client.

A thin layer over ``opentelemetry-instrumentation-dbapi``::

    from trino_otel import TrinoInstrumentor

    TrinoInstrumentor().instrument()
"""

from __future__ import annotations

import functools
from collections.abc import Collection
from typing import Any, cast

import trino.client
import trino.dbapi
from opentelemetry import propagate
from opentelemetry.instrumentation import dbapi
from opentelemetry.instrumentation.instrumentor import BaseInstrumentor
from opentelemetry.instrumentation.utils import is_instrumentation_enabled, unwrap
from wrapt import wrap_function_wrapper

from trino_otel._dbapi import TrinoIntegration
from trino_otel.version import __version__

__all__ = ["TrinoInstrumentor", "__version__"]

# Upstream annotates the module and the factory too narrowly for how it uses them.
_DBAPI = cast(Any, trino.dbapi)

_CONNECTION_ATTRIBUTES = {
    "database": "catalog",
    "host": "host",
    "port": "port",
    "user": "user",
}


class TrinoInstrumentor(BaseInstrumentor):
    """Instruments ``trino.dbapi``, including when used through SQLAlchemy."""

    def instrumentation_dependencies(self) -> Collection[str]:
        return ("trino >= 0.330.0",)

    def _instrument(self, **kwargs: Any) -> None:
        """Options, all keyword-only and optional:

        tracer_provider, meter_provider: default to the global providers.
        capture_statement: record the SQL text on spans (default True).
        capture_fetch: trace reading the results in a separate span (default True).
        capture_parameters: record query parameters (default False).
        enable_commenter, commenter_options, enable_attribute_commenter:
            passed through to the DB-API instrumentation's SQLCommenter support.
        """
        dbapi.wrap_connect(
            "trino_otel",
            _DBAPI,
            "connect",
            "trino",
            connection_attributes=_CONNECTION_ATTRIBUTES,
            version=__version__,
            tracer_provider=kwargs.get("tracer_provider"),
            meter_provider=kwargs.get("meter_provider"),
            capture_parameters=kwargs.get("capture_parameters", False),
            enable_commenter=kwargs.get("enable_commenter", False),
            commenter_options=kwargs.get("commenter_options"),
            enable_attribute_commenter=kwargs.get("enable_attribute_commenter", False),
            db_api_integration_factory=cast(
                Any,
                functools.partial(
                    TrinoIntegration,
                    capture_statement=kwargs.get("capture_statement", True),
                    capture_fetch=kwargs.get("capture_fetch", True),
                ),
            ),
        )
        wrap_function_wrapper(trino.client, "TrinoRequest.post", _post_with_trace_context)

    def _uninstrument(self, **kwargs: Any) -> None:
        dbapi.unwrap_connect(_DBAPI, "connect")
        unwrap(trino.client.TrinoRequest, "post")


def _post_with_trace_context(wrapped, instance, args, kwargs):
    """Send the current trace context with the request that submits a statement.

    Trino reads it once, when it creates the query, so the polling requests that
    follow don't need it.
    """
    if not is_instrumentation_enabled():
        return wrapped(*args, **kwargs)

    def post(sql, additional_http_headers=None):
        headers = dict(additional_http_headers or {})
        propagate.inject(headers)
        return wrapped(sql, headers)

    return post(*args, **kwargs)
