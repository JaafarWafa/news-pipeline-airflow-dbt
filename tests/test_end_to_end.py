"""Run the real steps on two days of sample news, the second day twice."""

import os
import subprocess
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
DBT = Path(sys.executable).parent / "dbt"


def test_two_days_then_a_rerun(tmp_path):
    env = os.environ | {"NEWS_DATA_DIR": str(tmp_path), "NEWS_FEEDS_DIR": str(tmp_path / "feeds")}

    def step(*command):
        done = subprocess.run([str(c) for c in command], cwd=ROOT, env=env, capture_output=True, text=True, check=False)
        assert done.returncode == 0, done.stdout + done.stderr

    def run_day(day):
        step(sys.executable, "-m", "pipeline.collect", day)
        step(sys.executable, "-m", "pipeline.clean", day)
        step(DBT, "build", "--project-dir", "dbt", "--profiles-dir", "dbt")
        step(sys.executable, "-m", "pipeline.publish")
        with duckdb.connect(str(tmp_path / "warehouse" / "news.duckdb"), read_only=True) as db:
            return db.sql("select count(*) from marts.fct_articles").fetchall()[0][0]

    (tmp_path / "warehouse").mkdir()
    step(sys.executable, "scripts/make_sample_feeds.py", tmp_path / "feeds", "2026-12-27", "--days", "2")

    first_day = run_day("2026-12-26")
    second_day = run_day("2026-12-27")
    rerun = run_day("2026-12-27")

    # The feeds of day two still show 3 articles of day one for each of the 26 feeds.
    with (tmp_path / "raw/collected_date=2026-12-27/articles.jsonl").open() as file:
        collected_on_day_two = sum(1 for _ in file)
    assert second_day == first_day + collected_on_day_two - 3 * 26
    assert rerun == second_day  # running a day again changes nothing
    assert (tmp_path / "published" / "fct_trending_terms.parquet").exists()
