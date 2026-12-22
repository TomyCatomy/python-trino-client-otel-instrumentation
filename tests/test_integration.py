import os

import pytest
import trino.dbapi

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif("TRINO_HOST" not in os.environ, reason="TRINO_HOST is not set"),
]


@pytest.mark.parametrize("params", [None, [5]])
def test_real_server(instrument, exporter, params):
    instrument()
    connection = trino.dbapi.connect(
        host=os.environ["TRINO_HOST"],
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="tester",
        catalog="tpch",
        schema="tiny",
        legacy_prepared_statements=False,
    )
    cursor = connection.cursor()
    where = " WHERE nationkey < ?" if params else ""
    cursor.execute(f"SELECT count(*) FROM nation{where}", params)
    assert cursor.fetchall() == [[5 if params else 25]]

    span, fetch = exporter.get_finished_spans()
    assert fetch.attributes["trino.fetch.rows"] == 1
    assert fetch.attributes["trino.fetch.exhausted"] is True
    assert "trino.stats.elapsed_time_ms" in fetch.attributes
    assert span.attributes["trino.query_id"] == cursor.query_id
    assert span.attributes["db.namespace"] == "tpch|tiny"
