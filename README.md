# python-trino-client-otel-instrumentation

OpenTelemetry instrumentation for the [Trino Python client](https://github.com/trinodb/trino-python-client).
It's a thin layer over
[`opentelemetry-instrumentation-dbapi`](https://github.com/open-telemetry/opentelemetry-python-contrib/tree/main/instrumentation/opentelemetry-instrumentation-dbapi).

This is an unofficial project, not affiliated with OpenTelemetry or Trino.

## What it adds to the DB-API instrumentation

- Works with `opentelemetry-instrument`, with no code changes
- Sends the trace context to Trino, so server spans join your trace
- Creates one span per `execute()`, not one per polling request
- Records the connection's catalog and schema, the Trino query ID, and the Trino error name
- Records query stats when the query has finished by the time `execute()` returns
- Can leave the SQL text out of spans

## Install

Not on PyPI yet, so install from GitHub:

```bash
pip install "git+https://github.com/TomyCatomy/python-trino-client-otel-instrumentation"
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

### Options

Pass these to `instrument()`:

| Option | Default | Effect |
| --- | --- | --- |
| `capture_statement` | `True` | Record the SQL text, including any inline literals |
| `capture_parameters` | `False` | Record query parameters |
| `tracer_provider`, `meter_provider` | global | Providers to use |
| `enable_commenter`, `commenter_options`, `enable_attribute_commenter` | off | SQLCommenter support, passed to the DB-API instrumentation |

## Attributes

These come on top of the DB-API instrumentation's own attributes:

| Attribute | Example |
| --- | --- |
| `db.namespace` | `iceberg\|sales` |
| `trino.query_id` | `20261222_072500_00001_abcde` |
| `trino.error_name` | `TABLE_NOT_FOUND` |
| `trino.stats.*` | `queued_time_ms`, `elapsed_time_ms`, `cpu_time_ms`, `processed_rows`, `processed_bytes`, `peak_memory_bytes` |

The `trino.*` names are this project's own, not semantic conventions.

Query metrics come from the DB-API instrumentation, which emits them by default from 0.67b0.

## Limitations

- **Spans cover `execute()`, not fetching.** Trino streams results, so `execute()` can return
  while the query is still running. Most `SELECT` spans therefore have no `trino.stats.*`.
- **`db.namespace` is the connection's default**, not the tables a query touches. It doesn't
  follow `USE` statements.
- **`executemany()` is one span**, with the query ID of the last statement.
- **`capture_statement=False` doesn't filter error messages**, which can quote parts of the SQL.
- **SQLAlchemy** works through the same hook. Enabling
  `opentelemetry-instrumentation-sqlalchemy` too gives you two spans per query.
- The DB-API instrumentation has no hook for a custom cursor tracer, so this package replaces an
  internal attribute. CI tests the oldest and newest supported versions.

## Development

```bash
uv sync
uv run pytest
```

Integration tests run when `TRINO_HOST` is set:

```bash
docker run -d -p 8080:8080 trinodb/trino
TRINO_HOST=localhost uv run pytest -m integration
```

## License

Apache-2.0
