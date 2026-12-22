# Changelog

## 0.2.0 (unreleased)

- Trace reading results in a separate `fetch` span. Turn it off with `capture_fetch=False`.
- Record final query stats for `SELECT` queries, on the `fetch` span.
- `execute()` and `executemany()` return the traced cursor instead of the raw Trino one.

## 0.1.0

- First version: query spans with the Trino query ID, stats, error name, catalog and schema, and
  trace context propagation to the server.
