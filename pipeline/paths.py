"""Where each layer of data lives. Every step gets its paths from here."""

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FEEDS_CSV = ROOT / "dbt" / "seeds" / "feeds.csv"


def data_dir() -> Path:
    return Path(os.environ.get("NEWS_DATA_DIR", ROOT / "data")).resolve()


def raw_file(run_date: str) -> Path:
    """Articles exactly as the feeds sent them."""
    return data_dir() / "raw" / f"collected_date={run_date}" / "articles.jsonl"


def clean_dir(run_date: str) -> Path:
    """The same articles after the Spark cleaning step."""
    return data_dir() / "clean" / f"collected_date={run_date}"


def warehouse_file() -> Path:
    return data_dir() / "warehouse" / "news.duckdb"


def published_dir() -> Path:
    """Tested tables, ready for the dashboard."""
    return data_dir() / "published"
