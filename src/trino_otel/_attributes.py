"""Span attributes specific to Trino."""

from __future__ import annotations

from typing import Any

DB_NAMESPACE = "db.namespace"
QUERY_ID = "trino.query_id"
ERROR_NAME = "trino.error_name"
FETCH_ROWS = "trino.fetch.rows"
FETCH_WAIT = "trino.fetch.wait_ms"
FETCH_EXHAUSTED = "trino.fetch.exhausted"

# Keys of the ``stats`` object in Trino's client protocol.
_STATS = {
    "queuedTimeMillis": "trino.stats.queued_time_ms",
    "elapsedTimeMillis": "trino.stats.elapsed_time_ms",
    "cpuTimeMillis": "trino.stats.cpu_time_ms",
    "processedRows": "trino.stats.processed_rows",
    "processedBytes": "trino.stats.processed_bytes",
    "peakMemoryBytes": "trino.stats.peak_memory_bytes",
}


def stats_attributes(stats: dict[str, Any] | None) -> dict[str, Any]:
    """Final query stats, or nothing while the query is running and they still change."""
    if not stats or stats.get("state") != "FINISHED":
        return {}
    return {name: stats[key] for key, name in _STATS.items() if stats.get(key) is not None}


def error_attributes(error: Exception | None) -> dict[str, Any]:
    name = getattr(error, "error_name", None)
    return {ERROR_NAME: name} if name else {}
