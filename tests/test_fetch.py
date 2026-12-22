import pytest
import trino.client
import trino.dbapi
import trino.exceptions
from opentelemetry.context import Context
from opentelemetry.trace import StatusCode

from trino_otel._fetch import FetchIterator, end_fetch, trace_fetch

SELECT = "SELECT n FROM numbers"


def fetch_spans(exporter):
    return [span for span in exporter.get_finished_spans() if span.name == "fetch"]


def seconds(span):
    return (span.end_time - span.start_time) / 1e9


class FakeClock:
    """Stands in for the ``time`` module, so tests don't depend on real delays."""

    def __init__(self):
        self.now = 1_000_000_000

    def advance(self, seconds):
        self.now += int(seconds * 1e9)

    def perf_counter_ns(self):
        return self.now

    def time_ns(self):
        return self.now


@pytest.fixture
def clock(monkeypatch):
    clock = FakeClock()
    monkeypatch.setattr("trino_otel._fetch.time", clock)
    return clock


@pytest.mark.parametrize(
    "read",
    [
        lambda cursor: cursor.fetchall(),
        lambda cursor: list(cursor),
        lambda cursor: list(iter(cursor.fetchone, None)),
        lambda cursor: cursor.fetchmany(10),
    ],
    ids=["fetchall", "iterate", "fetchone", "fetchmany"],
)
def test_reading_everything(instrument, connect, exporter, read):
    instrument()
    cursor = connect().cursor()
    cursor.execute(SELECT)
    assert not fetch_spans(exporter)
    assert read(cursor) == [[1], [2]]

    query, fetch = exporter.get_finished_spans()
    assert fetch.parent.span_id == query.context.span_id
    assert fetch.context.trace_id == query.context.trace_id
    assert fetch.start_time >= query.start_time
    assert fetch.attributes["trino.query_id"] == "query_1"
    assert fetch.attributes["db.namespace"] == "iceberg|sales"
    assert fetch.attributes["trino.fetch.rows"] == 2
    assert fetch.attributes["trino.fetch.exhausted"] is True
    # Final stats, which weren't available when execute() returned.
    assert fetch.attributes["trino.stats.processed_rows"] == 7


def test_waiting_for_trino_is_measured(instrument, connect, server, exporter, clock):
    server.before_last_page = lambda: clock.advance(3)
    instrument()
    cursor = connect().cursor()
    cursor.execute(SELECT)
    cursor.fetchall()
    (fetch,) = fetch_spans(exporter)
    assert seconds(fetch) == 3
    assert fetch.attributes["trino.fetch.wait_ms"] == 3000


def test_a_slow_reader_is_not_counted_as_waiting(instrument, connect, exporter, clock):
    instrument()
    cursor = connect().cursor()
    cursor.execute(SELECT)
    for _ in cursor:
        clock.advance(2)
    (fetch,) = fetch_spans(exporter)
    assert seconds(fetch) == 4
    assert fetch.attributes["trino.fetch.wait_ms"] == 0


needs_context_manager = pytest.mark.skipif(
    not hasattr(trino.dbapi.Cursor, "__enter__"), reason="cursors can't be used with `with`"
)


@pytest.mark.parametrize(
    "how",
    ["close", "cancel", pytest.param("with", marks=needs_context_manager), "drop", "execute"],
)
def test_partly_read_results(instrument, connect, exporter, clock, how):
    instrument()
    cursor = connect().cursor()
    cursor.execute(SELECT)
    assert cursor.fetchone() == [1]
    clock.advance(60)
    if how == "with":
        with cursor:
            pass
    elif how == "drop":
        del cursor
    elif how == "execute":
        cursor.execute(SELECT)
    else:
        getattr(cursor, how)()

    (fetch,) = fetch_spans(exporter)
    assert fetch.attributes["trino.fetch.rows"] == 1
    assert fetch.attributes["trino.fetch.exhausted"] is False
    assert fetch.attributes["trino.query_id"] == "query_1"
    assert seconds(fetch) == 0  # ends at the last read, not at close


def test_error_while_reading(instrument, connect, exporter):
    instrument()
    cursor = connect().cursor()
    cursor.execute("SELECT * FROM broken")
    with pytest.raises(trino.exceptions.TrinoUserError):
        cursor.fetchall()
    query, fetch = exporter.get_finished_spans()
    assert query.status.status_code is StatusCode.UNSET
    assert fetch.status.status_code is StatusCode.ERROR
    assert fetch.attributes["trino.error_name"] == "TABLE_NOT_FOUND"
    assert fetch.attributes["trino.fetch.exhausted"] is False
    assert [event.name for event in fetch.events] == ["exception"]


@pytest.mark.skipif(
    not hasattr(trino.client, "SegmentIterator"), reason="the client has no spooling support"
)
def test_spooled_results(instrument, connect, exporter):
    instrument()
    cursor = connect().cursor()
    cursor.execute("SELECT * FROM spooled")
    assert cursor.fetchall() == [[1], [2], [3]]
    (fetch,) = fetch_spans(exporter)
    assert fetch.attributes["trino.fetch.rows"] == 3


def test_no_span_when_nothing_is_read(instrument, connect, exporter):
    instrument()
    cursor = connect().cursor()
    cursor.execute(SELECT)
    cursor.close()
    cursor.execute("INSERT INTO t VALUES 1, 2")
    cursor.fetchall()
    assert not fetch_spans(exporter)


def test_can_be_turned_off(instrument, connect, exporter):
    instrument(capture_fetch=False)
    cursor = connect().cursor()
    cursor.execute(SELECT)
    assert cursor.fetchall() == [[1], [2]]
    assert not fetch_spans(exporter)


def test_execute_returns_the_traced_cursor(instrument, connect):
    instrument()
    cursor = connect().cursor()
    assert cursor.execute(SELECT) is cursor


def test_reading_on_after_an_error(tracer_provider, exporter):
    """Trino's client can resume after a failed download, so the wrapper must too."""

    class Flaky:
        results = [[1], ConnectionError("download failed"), [2]]

        def __next__(self):
            if not self.results:
                raise StopIteration
            result = self.results.pop(0)
            if isinstance(result, Exception):
                raise result
            return result

    class Query:
        stats = None

    rows = FetchIterator(Flaky(), Query(), tracer_provider.get_tracer("test"), Context(), {})
    assert next(rows) == [1]
    with pytest.raises(ConnectionError):
        next(rows)
    assert next(rows) == [2]
    with pytest.raises(StopIteration):
        next(rows)
    (fetch,) = fetch_spans(exporter)
    assert fetch.attributes["trino.fetch.rows"] == 1


@pytest.mark.parametrize("missing", ["_query", "_iterator"])
def test_renamed_private_attributes_do_not_break_queries(tracer_provider, missing):
    class RenamedCursor:
        _query = object()
        _iterator = iter([[1]])

    delattr(RenamedCursor, missing)
    cursor = RenamedCursor()
    trace_fetch(cursor, tracer_provider.get_tracer("test"), Context(), {})
    end_fetch(cursor)
    assert not isinstance(getattr(cursor, "_iterator", None), FetchIterator)
