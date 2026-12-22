"""A small HTTP server that speaks enough of Trino's client protocol for tests."""

import base64
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import trino.dbapi
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from trino_otel import TrinoInstrumentor

COLUMN = {
    "name": "n",
    "type": "bigint",
    "typeSignature": {"rawType": "bigint", "arguments": []},
}


class FakeTrino(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.requests = []  # (method, headers, body)
        self.queries = 0
        self.before_last_page = lambda: None  # called before the last page of a SELECT

    @property
    def posts(self):
        return [r for r in self.requests if r[0] == "POST"]

    def page(self, query_id, state, **fields):
        stats = {"state": state, "processedRows": 7, "cpuTimeMillis": 3}
        return {"id": query_id, "infoUri": "http://info", "stats": stats, **fields}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, body):
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def next_uri(self, kind, query_id, step):
        return f"http://127.0.0.1:{self.server.server_port}/{kind}/{query_id}/{step}"

    def do_POST(self):
        sql = self.rfile.read(int(self.headers["Content-Length"])).decode()
        self.server.requests.append(("POST", self.headers, sql))
        self.server.queries += 1
        query_id = f"query_{self.server.queries}"
        kinds = {"missing": "fail", "INSERT": "insert", "spooled": "spooled", "broken": "broken"}
        kind = next((kind for word, kind in kinds.items() if word in sql), "select")
        self.reply(self.server.page(query_id, "QUEUED", nextUri=self.next_uri(kind, query_id, 1)))

    def do_GET(self):
        self.server.requests.append(("GET", self.headers, ""))
        _, kind, query_id, step = self.path.split("/")
        page = self.server.page
        if kind == "fail" or (kind == "broken" and step == "2"):
            error = {
                "message": "Table missing",
                "errorCode": 46,
                "errorName": "TABLE_NOT_FOUND",
                "errorType": "USER_ERROR",
            }
            self.reply(page(query_id, "FAILED", error=error))
        elif kind == "insert":
            self.reply(page(query_id, "FINISHED", updateType="INSERT", updateCount=2))
        elif kind == "spooled":
            data = base64.b64encode(b"[[1], [2], [3]]").decode()
            metadata = {"rowOffset": 0, "rowsCount": 3, "segmentSize": 15}
            segment = {"type": "inline", "data": data, "metadata": metadata}
            rows = {"encoding": "json", "segments": [segment]}
            self.reply(page(query_id, "FINISHED", columns=[COLUMN], data=rows))
        elif step == "1":
            self.reply(
                page(
                    query_id,
                    "RUNNING",
                    columns=[COLUMN],
                    data=[[1]],
                    nextUri=self.next_uri(kind, query_id, 2),
                )
            )
        else:
            self.server.before_last_page()
            self.reply(page(query_id, "FINISHED", columns=[COLUMN], data=[[2]]))

    def do_DELETE(self):
        self.send_response(204)
        self.end_headers()


@pytest.fixture
def server():
    fake = FakeTrino()
    threading.Thread(target=fake.serve_forever, daemon=True).start()
    yield fake
    fake.shutdown()
    fake.server_close()


@pytest.fixture
def exporter():
    return InMemorySpanExporter()


@pytest.fixture
def tracer_provider(exporter):
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider


@pytest.fixture
def metric_reader():
    return InMemoryMetricReader()


@pytest.fixture
def instrument(tracer_provider, metric_reader):
    instrumentor = TrinoInstrumentor()

    def start(**options):
        instrumentor.instrument(
            tracer_provider=tracer_provider,
            meter_provider=MeterProvider(metric_readers=[metric_reader]),
            **options,
        )

    yield start
    if instrumentor.is_instrumented_by_opentelemetry:
        instrumentor.uninstrument()


@pytest.fixture
def connect(server):
    def _connect(**options):
        settings = {
            "host": "127.0.0.1",
            "port": server.server_port,
            "user": "tester",
            "catalog": "iceberg",
            "schema": "sales",
            "legacy_prepared_statements": False,
        }
        return trino.dbapi.connect(**{**settings, **options})

    return _connect
