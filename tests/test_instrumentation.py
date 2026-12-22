from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import entry_points, version

import pytest
import trino.client
import trino.dbapi
import trino.exceptions
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.instrumentation.utils import suppress_instrumentation
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.sampling import ALWAYS_OFF
from opentelemetry.trace import SpanKind, StatusCode
from sqlalchemy import create_engine, text

from trino_otel import TrinoInstrumentor
from trino_otel._fetch import FetchIterator


def ids(span):
    return f"{span.context.trace_id:032x}", f"{span.context.span_id:016x}"


def sent_ids(post):
    """Trace and span IDs a request carried. The flags vary between SDK versions."""
    return tuple(post[1]["traceparent"].split("-")[1:3])


def test_select(instrument, connect, server, exporter):
    instrument()
    cursor = connect().cursor()
    cursor.execute("SELECT n FROM numbers")
    assert cursor.fetchall() == [[1], [2]]

    span, fetch = exporter.get_finished_spans()  # polling adds no spans
    assert fetch.name == "fetch"
    assert span.name == "SELECT"
    assert span.kind is SpanKind.CLIENT
    assert span.attributes["db.system"] == "trino"
    assert span.attributes["db.name"] == "iceberg"
    assert span.attributes["db.namespace"] == "iceberg|sales"
    assert span.attributes["db.user"] == "tester"
    assert span.attributes["db.statement"] == "SELECT n FROM numbers"
    assert span.attributes["trino.query_id"] == "query_1"
    # The query was still running when execute() returned.
    assert not [key for key in span.attributes if key.startswith("trino.stats.")]
    assert sent_ids(server.posts[0]) == ids(span)


def test_span_joins_the_callers_trace(instrument, connect, server, exporter, tracer_provider):
    instrument()
    with tracer_provider.get_tracer("app").start_as_current_span("job") as job:
        connect().cursor().execute("SELECT 1")
    span = exporter.get_finished_spans()[0]
    assert span.parent.span_id == job.get_span_context().span_id
    assert sent_ids(server.posts[0]) == ids(span)


def test_finished_statement_records_stats(instrument, connect, exporter):
    instrument()
    connect().cursor().execute("INSERT INTO t VALUES 1, 2")
    (span,) = exporter.get_finished_spans()
    assert span.attributes["trino.stats.processed_rows"] == 7
    assert span.attributes["trino.stats.cpu_time_ms"] == 3


def test_failed_query(instrument, connect, exporter):
    instrument()
    with pytest.raises(trino.exceptions.TrinoUserError):
        connect().cursor().execute("SELECT * FROM missing")
    (span,) = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes["trino.query_id"] == "query_1"
    assert span.attributes["trino.error_name"] == "TABLE_NOT_FOUND"


def test_previous_query_id_is_not_reused(instrument, connect, exporter):
    instrument()
    cursor = connect().cursor()
    cursor.execute("INSERT INTO t VALUES 1")
    with pytest.raises(trino.exceptions.NotSupportedError):
        cursor.execute("INSERT INTO t VALUES ?", [object()])
    first, second = exporter.get_finished_spans()
    assert first.attributes["trino.query_id"] == "query_1"
    assert "trino.query_id" not in second.attributes
    assert "trino.stats.processed_rows" not in second.attributes


def test_parameters(instrument, connect, server, exporter):
    instrument()
    connect().cursor().execute("SELECT n FROM t WHERE n = ?", ["private-value"])
    (span,) = exporter.get_finished_spans()
    assert span.attributes["db.statement"] == "SELECT n FROM t WHERE n = ?"
    assert "private-value" not in str(dict(span.attributes))
    assert "private-value" in server.posts[0][2]


def test_parameters_can_be_captured(instrument, connect, exporter):
    instrument(capture_parameters=True)
    connect().cursor().execute("SELECT n FROM t WHERE n = ?", [42])
    (span,) = exporter.get_finished_spans()
    assert span.attributes["db.statement.parameters"] == "[42]"


def test_legacy_prepared_statements(instrument, connect, server, exporter):
    instrument()
    connect(legacy_prepared_statements=True).cursor().execute("SELECT n FROM t WHERE n = ?", [42])
    (span,) = exporter.get_finished_spans()
    assert [post[2].split()[0] for post in server.posts] == ["PREPARE", "EXECUTE", "DEALLOCATE"]
    assert [sent_ids(post) for post in server.posts] == [ids(span)] * 3
    assert span.attributes["trino.query_id"] == "query_2"  # the EXECUTE
    assert span.attributes["db.statement"] == "SELECT n FROM t WHERE n = ?"


def test_sqlcommenter(instrument, connect, server, exporter):
    instrument(enable_commenter=True)
    connect().cursor().execute("SELECT 1")
    (span,) = exporter.get_finished_spans()
    sent = server.posts[0][2]
    assert sent.startswith("SELECT 1 /*")
    assert ids(span)[0] in sent
    assert span.attributes["db.statement"] == "SELECT 1"


def test_unsampled(connect, server):
    TrinoInstrumentor().instrument(tracer_provider=TracerProvider(sampler=ALWAYS_OFF))
    try:
        cursor = connect().cursor()
        cursor.execute("SELECT n FROM numbers")
        # No per-row cost for a trace nobody will see.
        assert not isinstance(cursor._iterator, FetchIterator)
        assert cursor.fetchall() == [[1], [2]]
    finally:
        TrinoInstrumentor().uninstrument()
    # Trino is told not to sample either.
    assert int(server.posts[0][1]["traceparent"][-2:], 16) & 1 == 0


def test_threads_do_not_mix(instrument, connect, server, exporter):
    instrument()

    def run(number):
        cursor = connect().cursor()
        cursor.execute(f"SELECT {number}")
        cursor.fetchall()

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(run, range(40)))

    spans = exporter.get_finished_spans()
    queries = {span.context.span_id: span for span in spans if span.name == "SELECT"}
    fetches = [span for span in spans if span.name == "fetch"]
    assert len(queries) == len(fetches) == 40
    for fetch in fetches:
        query = queries[fetch.parent.span_id]
        assert fetch.attributes["trino.query_id"] == query.attributes["trino.query_id"]
    sent = {post[2]: sent_ids(post) for post in server.posts}
    assert sent == {span.attributes["db.statement"]: ids(span) for span in queries.values()}


def test_executemany_is_one_span(instrument, connect, server, exporter):
    instrument()
    connect().cursor().executemany("INSERT INTO t VALUES ?", [[1], [2]])
    (span,) = exporter.get_finished_spans()
    assert span.attributes["trino.query_id"] == "query_2"
    assert [sent_ids(post) for post in server.posts] == [ids(span)] * 2


def test_statement_can_be_left_out(instrument, connect, exporter):
    instrument(capture_statement=False)
    connect().cursor().execute("SELECT 'secret'")
    (span,) = exporter.get_finished_spans()
    assert span.name == "SELECT"
    assert "secret" not in str(dict(span.attributes))
    assert "db.statement" not in span.attributes


def test_connection_without_catalog(instrument, connect, exporter):
    instrument()
    connect(catalog=None, schema=None).cursor().execute("SELECT 1")
    (span,) = exporter.get_finished_spans()
    assert "db.namespace" not in span.attributes


@pytest.mark.skipif(
    int(version("opentelemetry-instrumentation-dbapi").split(".")[1].split("b")[0]) < 67,
    reason="metrics are opt-in before 0.67b0",
)
def test_metrics_use_the_same_namespace(instrument, connect, metric_reader):
    instrument()
    connect().cursor().execute("INSERT INTO t VALUES 1, 2")
    metrics = {
        metric.name: metric
        for resource in metric_reader.get_metrics_data().resource_metrics
        for scope in resource.scope_metrics
        for metric in scope.metrics
    }
    (point,) = metrics["db.client.operation.duration"].data.data_points
    assert point.attributes["db.namespace"] == "iceberg|sales"


def test_suppressed(instrument, connect, server, exporter):
    instrument()
    with suppress_instrumentation():
        connect().cursor().execute("SELECT 1")
    assert not exporter.get_finished_spans()
    assert "traceparent" not in server.posts[0][1]


def test_uninstrument(instrument, connect, server, exporter):
    original_connect, original_post = trino.dbapi.connect, trino.client.TrinoRequest.post
    instrument()
    TrinoInstrumentor().uninstrument()
    assert trino.dbapi.connect is original_connect
    assert trino.client.TrinoRequest.post is original_post
    connect().cursor().execute("SELECT 1")
    assert not exporter.get_finished_spans()
    assert "traceparent" not in server.posts[0][1]


def test_sqlalchemy(instrument, server, exporter):
    instrument()
    engine = create_engine(
        f"trino://tester@127.0.0.1:{server.server_port}/iceberg/sales",
        connect_args={"legacy_prepared_statements": False},
    )
    with engine.connect() as connection:
        rows = connection.execute(text("SELECT n FROM numbers")).fetchall()
    engine.dispose()
    assert [tuple(row) for row in rows] == [(1,), (2,)]
    span = next(
        s
        for s in exporter.get_finished_spans()
        if "numbers" in s.attributes.get("db.statement", "")
    )
    assert span.attributes["db.namespace"] == "iceberg|sales"
    assert span.attributes["trino.query_id"].startswith("query_")
    fetch = next(
        s
        for s in exporter.get_finished_spans()
        if s.name == "fetch" and s.parent.span_id == span.context.span_id
    )
    assert fetch.attributes["trino.fetch.rows"] == 2
    assert fetch.attributes["trino.fetch.exhausted"] is True


def test_alongside_requests_instrumentation(instrument, connect, server, exporter, tracer_provider):
    RequestsInstrumentor().instrument(tracer_provider=tracer_provider)
    try:
        instrument()
        connect().cursor().execute("SELECT 1")
    finally:
        RequestsInstrumentor().uninstrument()
    query = next(s for s in exporter.get_finished_spans() if s.name == "SELECT")
    http_post = next(s for s in exporter.get_finished_spans() if s.name == "POST")
    assert http_post.parent.span_id == query.context.span_id
    assert sent_ids(server.posts[0]) == ids(http_post)


def test_entry_point():
    (entry_point,) = entry_points(group="opentelemetry_instrumentor", name="trino")
    assert entry_point.load() is TrinoInstrumentor
