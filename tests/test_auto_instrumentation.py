"""Runs ``opentelemetry-instrument`` the way a user would, in its own process."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

APP = """
import sys
import trino.dbapi

connection = trino.dbapi.connect(
    host="127.0.0.1", port=int(sys.argv[1]), user="tester", catalog="iceberg", schema="sales"
)
cursor = connection.cursor()
cursor.execute("SELECT n FROM numbers")
assert cursor.fetchall() == [[1], [2]]
"""


def run_app(server, **env):
    command = Path(sys.executable).with_name("opentelemetry-instrument")
    result = subprocess.run(
        [command, sys.executable, "-c", APP, str(server.server_port)],
        env={
            **os.environ,
            "OTEL_TRACES_EXPORTER": "console",
            "OTEL_METRICS_EXPORTER": "none",
            "OTEL_LOGS_EXPORTER": "none",
            "OTEL_PYTHON_DISABLED_INSTRUMENTATIONS": "requests",
            **env,
        },
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    spans, rest, decoder = {}, result.stdout.strip(), json.JSONDecoder()
    while rest:
        span, end = decoder.raw_decode(rest)
        spans[span["name"]] = span
        rest = rest[end:].strip()
    return spans


def test_no_code_changes(server):
    spans = run_app(server)
    assert set(spans) == {"SELECT", "fetch"}
    assert spans["SELECT"]["attributes"]["db.statement"] == "SELECT n FROM numbers"
    assert spans["fetch"]["parent_id"] == spans["SELECT"]["context"]["span_id"]
    trace_id = spans["SELECT"]["context"]["trace_id"].removeprefix("0x")
    assert trace_id in server.posts[0][1]["traceparent"]


@pytest.mark.parametrize("mode", ["database", "database/dup"])
def test_stable_attribute_names(server, mode):
    attributes = run_app(server, OTEL_SEMCONV_STABILITY_OPT_IN=mode)["SELECT"]["attributes"]
    assert attributes["db.system.name"] == "trino"
    assert attributes["db.query.text"] == "SELECT n FROM numbers"
    assert attributes["db.namespace"] == "iceberg|sales"
    assert ("db.statement" in attributes) == (mode == "database/dup")
