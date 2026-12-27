"""Step 1: read the RSS feeds and save the articles of one day, untouched.

python -m pipeline.collect 2026-12-27
"""

import argparse
import csv
import hashlib
import json
import logging
import os
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import feedparser

from pipeline.paths import FEEDS_CSV, raw_file

log = logging.getLogger("collect")

TIMEOUT_SECONDS = 20
MIN_SUCCESS_RATE = 0.5
NOTHING_TO_DO = 99  # Airflow marks a task that exits with 99 as skipped, not failed


def content_hash(title: str, link: str) -> str:
    """Same title and same link means same article."""
    return hashlib.md5((title + link).encode("utf-8")).hexdigest()


def download(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "news-pipeline/1.0"})
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
        return response.read()


def parse_feed(content: bytes, feed: dict, collected_at: str) -> list[dict]:
    articles = []
    for entry in feedparser.parse(content).entries:
        title = entry.get("title", "").strip()
        link = entry.get("link", "").strip()
        if not title:
            continue
        articles.append(
            {
                "content_hash": content_hash(title, link),
                "source": feed["source"],
                "category": feed["category"],
                "language": feed["language"],
                "title": title,
                "summary": entry.get("summary") or None,
                "link": link or None,
                # Kept as raw text: the formats differ, Spark harmonizes them.
                "published": entry.get("published") or entry.get("updated") or None,
                "collected_at": collected_at,
            }
        )
    return articles


def read_feed(feed: dict, run_date: str, collected_at: str) -> list[dict] | None:
    """Return the articles of one feed, or None if the feed is unavailable."""
    local = os.environ.get("NEWS_FEEDS_DIR")
    try:
        if local:
            content = (Path(local) / run_date / f"{feed['source']}.xml").read_bytes()
        else:
            content = download(feed["url"])
    except (OSError, ValueError) as error:
        log.warning("%s is unavailable: %s", feed["source"], error)
        return None

    articles = parse_feed(content, feed, collected_at)
    if not articles:
        log.warning("%s sent no articles", feed["source"])
        return None
    return articles


def merge(existing: list[dict], new: list[dict]) -> list[dict]:
    """Add new articles without duplicates, so running twice in a day is safe."""
    by_hash = {article["content_hash"]: article for article in existing}
    for article in new:
        by_hash.setdefault(article["content_hash"], article)
    return list(by_hash.values())


def collect(run_date: str) -> Path:
    target = raw_file(run_date)
    now = datetime.now(timezone.utc)
    local = os.environ.get("NEWS_FEEDS_DIR")

    # A feed only shows today's news. Reading it for a past day would store
    # today's articles under the wrong date, so a past day reuses its raw file.
    if not local and run_date != now.date().isoformat():
        if target.exists():
            log.info("%s was already collected, reusing its raw file", run_date)
            return target
        log.warning("RSS feeds have no history: %s cannot be collected now", run_date)
        raise SystemExit(NOTHING_TO_DO)

    collected_at = f"{run_date}T18:00:00+00:00" if local else now.isoformat(timespec="seconds")
    with FEEDS_CSV.open(encoding="utf-8") as file:
        feeds = list(csv.DictReader(file))
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda feed: read_feed(feed, run_date, collected_at), feeds))

    working = [result for result in results if result is not None]
    if len(working) < MIN_SUCCESS_RATE * len(feeds):
        raise SystemExit(f"Only {len(working)} of {len(feeds)} feeds answered, stopping")

    existing = []
    if target.exists():
        with target.open(encoding="utf-8") as file:
            existing = [json.loads(line) for line in file]
    articles = merge(existing, [article for result in working for article in result])

    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_suffix(".tmp")
    with partial.open("w", encoding="utf-8") as file:
        for article in articles:
            file.write(json.dumps(article, ensure_ascii=False) + "\n")
    partial.replace(target)
    log.info("%d articles from %d of %d feeds", len(articles), len(working), len(feeds))
    return target


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_date", type=lambda d: datetime.strptime(d, "%Y-%m-%d").date().isoformat())
    collect(parser.parse_args().run_date)
