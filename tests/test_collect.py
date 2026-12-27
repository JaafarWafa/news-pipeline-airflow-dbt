from datetime import datetime, timezone

import pytest

from pipeline import collect as step

FEED = {"source": "BBC_World", "category": "world", "language": "en", "url": "https://example.com"}
RSS = b"""<rss version="2.0"><channel>
<item><title>Peace talks resume</title><link>https://example.com/1</link>
<pubDate>Sun, 27 Dec 2026 10:00:00 GMT</pubDate><description>Details</description></item>
<item><title>No date here</title><link>https://example.com/2</link></item>
<item><link>https://example.com/3</link></item>
</channel></rss>"""
TODAY = datetime.now(timezone.utc).date().isoformat()


@pytest.fixture(autouse=True)
def isolated_data(tmp_path, monkeypatch):
    monkeypatch.setenv("NEWS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("NEWS_FEEDS_DIR", raising=False)


def test_parse_feed_keeps_the_raw_date_and_skips_entries_without_title():
    articles = step.parse_feed(RSS, FEED, "2026-12-27T18:00:00+00:00")
    assert [a["title"] for a in articles] == ["Peace talks resume", "No date here"]
    assert articles[0]["published"] == "Sun, 27 Dec 2026 10:00:00 GMT"
    assert articles[1]["published"] is None


def test_collecting_twice_adds_no_duplicates(monkeypatch):
    monkeypatch.setattr(step, "download", lambda url: RSS)
    lines = step.collect(TODAY).read_text().splitlines()
    assert len(lines) == 2  # every feed sent the same two articles
    assert step.collect(TODAY).read_text().splitlines() == lines


def test_stops_when_most_feeds_are_down(monkeypatch):
    def fail(url):
        raise OSError("no network")

    monkeypatch.setattr(step, "download", fail)
    with pytest.raises(SystemExit, match="0 of"):
        step.collect(TODAY)


def test_past_day_is_never_filled_with_todays_news(monkeypatch):
    monkeypatch.setattr(step, "download", lambda url: RSS)
    with pytest.raises(SystemExit) as stop:
        step.collect("2026-01-01")
    assert stop.value.code == step.NOTHING_TO_DO
