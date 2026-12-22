# python-trino-client-otel-instrumentation

OpenTelemetry instrumentation for the [Trino Python client](https://github.com/trinodb/trino-python-client).
It's a thin layer over
[`opentelemetry-instrumentation-dbapi`](https://github.com/open-telemetry/opentelemetry-python-contrib/tree/main/instrumentation/opentelemetry-instrumentation-dbapi).

This is an unofficial project, not affiliated with OpenTelemetry or Trino.

## What it adds to the DB-API instrumentation

- Works with `opentelemetry-instrument`, with no code changes
- Sends the trace context to Trino, so server spans join your trace
- Creates one span per `execute()`, not one per polling request
- Traces reading the results in a separate `fetch` span
- Records the connection's catalog and schema, the Trino query ID, and the Trino error name
- Records final query stats
- Can leave the SQL text out of spans

## Install

```bash
pip install python-trino-client-otel-instrumentation
```

## Use

```python
import trino.dbapi
from trino_otel import TrinoInstrumentor

TrinoInstrumentor().instrument()

conn = trino.dbapi.connect(host="trino.example.com", user="me", catalog="iceberg", schema="sales")
conn.cursor().execute("SELECT 1")
```

Call `instrument()` before connecting, and call `trino.dbapi.connect` through the module.
A `connect` imported by name before `instrument()` runs isn't traced.

Without code changes:

```bash
opentelemetry-instrument python app.py
```

To see server spans in the same trace, enable tracing in Trino's `config.properties`:

```properties
tracing.enabled=true
otel.exporter.endpoint=http://collector.example.com:4317
```

### Sampling and baggage

Trino's sampler follows the caller's decision. Once this package sends the trace context, a query
from an unsampled trace isn't traced by Trino either, whatever sampling ratio the server has.

The trace context goes through your configured propagators. By default those include W3C baggage,
so any baggage your app sets is sent to Trino too.

### Options

Pass these to `instrument()`:

| Option | Default | Effect |
| --- | --- | --- |
| `capture_statement` | `True` | Record the SQL text, including any inline literals |
| `capture_fetch` | `True` | Trace reading the results |
| `capture_parameters` | `False` | Record query parameters |
| `tracer_provider`, `meter_provider` | global | Providers to use |
| `enable_commenter`, `commenter_options`, `enable_attribute_commenter` | off | SQLCommenter support, passed to the DB-API instrumentation |

## Fetch spans

Trino streams results, so `execute()` returns once the first rows arrive and much of the work
can happen while you read the rest. That part gets its own `fetch` span, a child of the query span:

- It starts at the first read and ends at the last one, even if the cursor is closed much later.
- Its duration includes the time your code spends between reads. `trino.fetch.wait_ms` is only the
  time spent waiting for rows, including decoding them, so compare the two to tell a slow query
  from a slow reader.
- It's exported when the results run out, or when the cursor is closed, reused or dropped.
- There's no `fetch` span if nothing is read, or if all rows had arrived when `execute()`
  returned, as with `INSERT`.

## Attributes

These come on top of the DB-API instrumentation's own attributes:

| Attribute | Example |
| --- | --- |
| `db.namespace` | `iceberg\|sales` |
| `trino.query_id` | `20261222_072500_00001_abcde` |
| `trino.error_name` | `TABLE_NOT_FOUND` |
| `trino.fetch.rows` | `1000` |
| `trino.fetch.wait_ms` | `412.7` |
| `trino.fetch.exhausted` | `true` if the results were read to the end |
| `trino.stats.*` | `queued_time_ms`, `elapsed_time_ms`, `cpu_time_ms`, `processed_rows`, `processed_bytes`, `peak_memory_bytes` |

`trino.stats.*` is only recorded once the query has finished: on the query span if that happens
before `execute()` returns, otherwise on the `fetch` span.

The `trino.*` names are this project's own, not semantic conventions.

Query metrics come from the DB-API instrumentation, which emits them by default from 0.67b0.

## Limitations

- **Fetch tracing adds about 0.5 µs per row**, or half a second per million. Turn it off with `capture_fetch=False`.
- **After a failed read, the `fetch` span has ended.** Rows from a retry aren't counted.
- **`db.namespace` is the connection's default**, not the tables a query touches. It doesn't
  follow `USE` statements.
- **`cursor.describe()` isn't traced**, nor are transaction start, commit and rollback.
- **`executemany()` is one span**, with the query ID of the last statement.
- **`capture_statement=False` doesn't filter error messages**, which can quote parts of the SQL.
- **SQLAlchemy** works through the same hook. Enabling
  `opentelemetry-instrumentation-sqlalchemy` too gives you two spans per query.
- The DB-API instrumentation has no hook for a custom cursor tracer, so this package replaces an
  internal attribute, and fetch spans rely on private attributes of Trino's cursor. CI tests the oldest and newest supported versions.

## Development

```bash
uv sync
uv run pytest
```

The integration tests need Docker. This starts Trino, Jaeger for its spans, and S3 storage for
spooled results:

```bash
docker compose -f tests/integration/compose.yaml up -d --wait
TRINO_HOST=localhost TRINO_SPOOLING=true uv run pytest -m integration
```

CI runs them against Trino 440, 476 and the latest release, with the oldest and newest supported
client. It also runs weekly, to catch upstream releases that break something.

### Releasing

1. Update `src/trino_otel/version.py` and `CHANGELOG.md`, and merge.
2. Publish a GitHub release tagged `v<version>`. That runs the tests and uploads to PyPI.

## License

Apache-2.0
