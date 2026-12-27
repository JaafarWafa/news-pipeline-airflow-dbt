#!/usr/bin/env bash
# Run every step of the pipeline on 10 days of invented news, without Airflow
# and without internet. Uses the python and dbt found on the PATH.
set -euo pipefail
cd "$(dirname "$0")/.."

export NEWS_DATA_DIR="$PWD/data-demo"
export NEWS_FEEDS_DIR="$NEWS_DATA_DIR/feeds"
rm -rf "$NEWS_DATA_DIR"
mkdir -p "$NEWS_DATA_DIR/warehouse"

python scripts/make_sample_feeds.py "$NEWS_FEEDS_DIR" 2026-12-27 --days 10
days=$(ls "$NEWS_FEEDS_DIR")

for day in $days; do python -m pipeline.collect "$day"; done
python -m pipeline.clean $days
dbt build --project-dir dbt --profiles-dir dbt
python -m pipeline.publish
