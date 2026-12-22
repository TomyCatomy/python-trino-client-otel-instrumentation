"""Tests against a real Trino server. See compose.yaml for how to start one."""

import os
import time
import uuid

import pytest
import requests
import trino.client
import trino.dbapi
import trino.exceptions
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.sampling import ALWAYS_OFF
from opentelemetry.trace import StatusCode, format_span_id, format_trace_id
from sqlalchemy import create_engine, text

from trino_otel import TrinoInstrumentor

HOST = os.environ.get("TRINO_HOST")
PORT = int(os.environ.get("TRINO_PORT", "8080"))
JAEGER_URL = os.environ.get("JAEGER_URL", "http://localhost:16686")
SPOOLING = os.environ.get("TRINO_SPOOLING") == "true"
CLIENT_CAN_SPOOL = hasattr(trino.client, "SegmentIterator")

ROWS = 200_000
LARGE_SELECT = f"SELECT orderkey, comment FROM tpch.sf1.orders LIMIT {ROWS}"

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(HOST is None, reason="TRINO_HOST is not set"),
]


@pytest.fixture(scope="module", autouse=True)
def server_ready():
    """Trino can report itself healthy shortly before it has a node to run queries on."""
    deadline = time.monotonic() + 60
    while True:
        try:
            connection = trino.dbapi.connect(host=HOST, port=PORT, user="tester")
            connection.cursor().execute("SELECT count(*) FROM tpch.tiny.nation").fetchall()
            return
        except trino.exceptions.Error:
            if time.monotonic() > deadline:
                raise
            time.sleep(1)


@pytest.fixture
def connect():
    def _connect(**options):
        settings = {
            "host": HOST,
            "port": PORT,
            "user": "tester",
            "catalog": "tpch",
            "schema": "tiny",
        }
        return trino.dbapi.connect(**{**settings, **options})

    return _connect


def server_spans(trace_id):
    """The spans Trino itself reported for a trace."""
    response = requests.get(f"{JAEGER_URL}/api/traces/{format_trace_id(trace_id)}", timeout=10)
    if response.status_code == 404:
        return []
    response.raise_for_status()
    return [span for trace in response.json()["data"] for span in trace["spans"]]


def joined_by_server(query):
    """Whether Trino reported spans below this query span, including its own query span."""
    trace_id, parent_id = query.context.trace_id, format_span_id(query.context.span_id)
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        spans = server_spans(trace_id)
        has_child = any(ref["spanID"] == parent_id for span in spans for ref in span["references"])
        values = [tag["value"] for span in spans for tag in span["tags"]]
        if has_child and query.attributes["trino.query_id"] in values:
            return True
        time.sleep(1)
    return False


@pytest.mark.parametrize("params", [None, [5]])
def test_query(instrument, connect, exporter, params):
    instrument()
    cursor = connect().cursor()
    where = " WHERE nationkey < ?" if params else ""
    cursor.execute(f"SELECT count(*) FROM nation{where}", params)
    assert cursor.fetchall() == [[5 if params else 25]]

    span, fetch = exporter.get_finished_spans()
    assert span.attributes["trino.query_id"] == cursor.query_id
    assert span.attributes["db.namespace"] == "tpch|tiny"
    assert fetch.attributes["trino.fetch.rows"] == 1
    assert fetch.attributes["trino.fetch.exhausted"] is True
    assert "trino.stats.elapsed_time_ms" in fetch.attributes


def test_server_spans_join_the_trace(instrument, connect, exporter):
    instrument()
    cursor = connect().cursor()
    cursor.execute("SELECT count(*) FROM nation")
    cursor.fetchall()
    query = exporter.get_finished_spans()[0]
    assert joined_by_server(query)


def test_server_follows_the_clients_sampling(connect, exporter, instrument):
    """An unsampled client trace isn't traced by Trino either."""
    unsampled = TracerProvider(sampler=ALWAYS_OFF)
    TrinoInstrumentor().instrument(tracer_provider=unsampled)
    try:
        with unsampled.get_tracer("app").start_as_current_span("job") as job:
            connect().cursor().execute("SELECT count(*) FROM nation").fetchall()
        unsampled_trace = job.get_span_context().trace_id
    finally:
        TrinoInstrumentor().uninstrument()

    # Once a later, sampled query shows up, the first would have too.
    instrument()
    connect().cursor().execute("SELECT count(*) FROM region").fetchall()
    query = exporter.get_finished_spans()[0]
    assert joined_by_server(query)
    assert not server_spans(unsampled_trace)


def check_large_select(cursor, exporter):
    cursor.execute(LARGE_SELECT)
    assert len(cursor.fetchall()) == ROWS
    query, fetch = exporter.get_finished_spans()
    assert "trino.stats.elapsed_time_ms" not in query.attributes  # still streaming
    assert fetch.attributes["trino.query_id"] == cursor.query_id
    assert fetch.attributes["trino.fetch.rows"] == ROWS
    assert fetch.attributes["trino.fetch.exhausted"] is True
    assert fetch.attributes["trino.stats.processed_rows"] >= ROWS
    duration_ms = (fetch.end_time - fetch.start_time) / 1e6
    assert 0 < fetch.attributes["trino.fetch.wait_ms"] <= duration_ms


def test_large_select(instrument, connect, exporter):
    instrument()
    options = {"encoding": None} if CLIENT_CAN_SPOOL else {}
    check_large_select(connect(**options).cursor(), exporter)


@pytest.mark.skipif(not (SPOOLING and CLIENT_CAN_SPOOL), reason="spooling isn't available")
def test_large_spooled_select(instrument, connect, exporter, monkeypatch):
    downloads = []
    data = trino.client.SpooledSegment.data

    def counted(segment):
        downloads.append(segment.uri)
        return data.fget(segment)

    monkeypatch.setattr(trino.client.SpooledSegment, "data", property(counted))
    instrument()
    check_large_select(connect().cursor(), exporter)
    assert downloads  # the rows really came through storage


def test_early_close(instrument, connect, exporter):
    instrument()
    cursor = connect().cursor()
    cursor.execute(LARGE_SELECT)
    cursor.fetchmany(10)
    cursor.close()
    _, fetch = exporter.get_finished_spans()
    assert fetch.attributes["trino.fetch.rows"] == 10
    assert fetch.attributes["trino.fetch.exhausted"] is False
    assert not [key for key in fetch.attributes if key.startswith("trino.stats.")]


def test_failed_query(instrument, connect, exporter):
    instrument()
    with pytest.raises(trino.exceptions.TrinoUserError) as error:
        connect().cursor().execute("SELECT * FROM does_not_exist")
    (span,) = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes["trino.error_name"] == "TABLE_NOT_FOUND"
    assert span.attributes["trino.query_id"] == error.value.query_id


def test_write(instrument, connect, exporter):
    instrument()
    table = f"memory.default.t_{uuid.uuid4().hex}"
    cursor = connect().cursor()
    cursor.execute(f"CREATE TABLE {table} AS SELECT * FROM nation")
    cursor.fetchall()
    cursor.execute(f"DROP TABLE {table}")
    cursor.fetchall()
    create = exporter.get_finished_spans()[0]
    assert create.name == "CREATE"
    assert create.attributes["trino.query_id"]


def test_transaction(instrument, connect, exporter):
    instrument()
    level = trino.dbapi.IsolationLevel.READ_UNCOMMITTED
    with connect(isolation_level=level) as connection:
        cursor = connection.cursor()
        cursor.execute("SELECT count(*) FROM nation")
        assert cursor.fetchall() == [[25]]
    assert [span.name for span in exporter.get_finished_spans()] == ["SELECT", "fetch"]


def test_sqlalchemy(instrument, exporter):
    instrument()
    engine = create_engine(f"trino://tester@{HOST}:{PORT}/tpch/tiny")
    with engine.connect() as connection:
        query = text("SELECT name FROM nation WHERE nationkey < :key ORDER BY name")
        rows = connection.execute(query, {"key": 3}).fetchall()
    engine.dispose()
    assert [row[0] for row in rows] == ["ALGERIA", "ARGENTINA", "BRAZIL"]
    query_ids = {
        span.name: span.attributes["trino.query_id"] for span in exporter.get_finished_spans()
    }
    assert query_ids["fetch"] == query_ids["SELECT"]
