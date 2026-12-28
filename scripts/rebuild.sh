#!/usr/bin/env bash
# Clean and model again every day already collected. Needed after a change in
# the cleaning rules, because dbt otherwise keeps the articles it already has.
#
#     docker compose exec airflow /opt/news/scripts/rebuild.sh
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -d /opt/news-venv/bin ]; then export PATH="/opt/news-venv/bin:$PATH"; fi
export NEWS_DATA_DIR="${NEWS_DATA_DIR:-$PWD/data}"

days=$(ls "$NEWS_DATA_DIR/raw" | cut -d= -f2)
python -m pipeline.clean $days
dbt build --full-refresh --project-dir dbt --profiles-dir dbt
python -m pipeline.publish
