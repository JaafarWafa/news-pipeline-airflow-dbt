"""Step 4: copy the tested tables to Parquet files for the dashboard.

    python -m pipeline.publish

It runs only when every dbt test has passed, so the dashboard keeps showing
the last good version if something breaks. It also means the dashboard never
opens the DuckDB file, which accepts a single writer at a time.
"""

import duckdb

from pipeline.paths import published_dir, warehouse_file

TABLES = ["dim_sources", "fct_category_daily", "fct_term_daily", "fct_trending_terms"]


def publish() -> None:
    target = published_dir()
    target.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(warehouse_file()), read_only=True) as connection:
        for table in TABLES:
            partial = target / f"{table}.tmp"
            connection.sql(f"select * from marts.{table}").write_parquet(str(partial))
            partial.replace(target / f"{table}.parquet")
            print(f"published {table}")


if __name__ == "__main__":
    publish()
