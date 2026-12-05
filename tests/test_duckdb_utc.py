"""Published timestamp boundaries use UTC in guarded DuckDB connections."""
from mapmover.duckdb_helpers import build_guarded_connection


def test_guarded_connection_casts_utc_year_boundary():
    con = build_guarded_connection(database=":memory:", configure_cloud=False)
    try:
        assert con.execute("SELECT current_setting('TimeZone')").fetchone()[0] == "UTC"
        year = con.execute(
            "SELECT EXTRACT(YEAR FROM CAST(TIMESTAMPTZ '2021-01-01 00:00:00+00' AS TIMESTAMP))"
        ).fetchone()[0]
        assert year == 2021
    finally:
        con.close()
