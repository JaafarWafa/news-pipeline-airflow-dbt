"""Write invented RSS feeds, to run the whole pipeline without internet.

    python scripts/make_sample_feeds.py data-demo/feeds 2026-12-27 --days 10

The headlines are made up. The defects are the ones real feeds have: articles
repeated from one day to the next, missing or unreadable dates, two date
formats, HTML inside summaries. The word "eclipse" rises on the last day, so
the trend table has something to find.
"""

import argparse
import csv
import random
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path
from xml.sax.saxutils import escape

FEEDS_CSV = Path(__file__).resolve().parent.parent / "dbt" / "seeds" / "feeds.csv"

WORDS = {
    "en": {
        "who": ["Ministers", "Researchers", "Investors", "Engineers", "Unions", "Voters", "Doctors", "Teachers"],
        "verb": ["debate", "question", "welcome", "study", "reject", "back", "review", "defend"],
        "what": {
            "world": ["border agreement", "peace talks", "refugee support", "flood recovery"],
            "business": ["interest rates", "energy prices", "shipping delays", "factory orders"],
            "technology": ["battery recycling", "chip factories", "open source models", "satellite internet"],
            "science": ["ocean warming", "vaccine trials", "ancient fossils", "telescope images"],
            "politics": ["budget vote", "pension reform", "election rules", "housing bill"],
            "sports": ["stadium plans", "transfer rules", "marathon records", "cup final"],
        },
        "where": ["in Lisbon", "in Nairobi", "in Toronto", "in Jakarta", "in Rabat", "in Warsaw", "in Lima"],
        "surge": "{who} travel to watch the solar eclipse {where}",
    },
    "fr": {
        "who": ["Les ministres", "Les chercheurs", "Les syndicats", "Les élus", "Les médecins", "Les étudiants"],
        "verb": ["contestent", "étudient", "défendent", "examinent", "soutiennent", "critiquent"],
        "what": {
            "world": ["l'accord de paix", "l'aide humanitaire", "la sécurité maritime"],
            "business": ["les prix de l'énergie", "la dette européenne", "l'emploi industriel"],
            "technology": ["la cybersécurité", "les données personnelles", "le réseau électrique"],
            "politics": ["la réforme des retraites", "le budget de l'État", "la loi logement"],
        },
        "where": ["à Marseille", "à Genève", "à Dakar", "à Montréal", "à Tunis", "à Bruxelles"],
        "surge": "{who} observent l'eclipse solaire {where}",
    },
}


def make_article(rng: random.Random, feed: dict, day: datetime, number: int, surge: bool) -> str:
    words = WORDS[feed["language"]]
    who, where = rng.choice(words["who"]), rng.choice(words["where"])
    if surge:
        title = words["surge"].format(who=who, where=where)
    else:
        title = f"{who} {rng.choice(words['verb'])} {rng.choice(words['what'][feed['category']])} {where}"
    link = f"https://example.com/{feed['source'].lower()}/{day:%Y-%m-%d}/{number}"
    published = day + timedelta(minutes=rng.randrange(0, 17 * 60))

    date = rng.choices(
        [
            f"<pubDate>{format_datetime(published, usegmt=True)}</pubDate>",
            f"<pubDate>{published.isoformat()}</pubDate>",
            "<pubDate>yesterday evening</pubDate>",
            "",
        ],
        weights=[70, 22, 3, 5],
    )[0]
    summary = "" if rng.random() < 0.1 else escape(f"<p>{title}. <a href='{link}'>&nbsp;</a></p>")
    return f"<item><title>{escape(title)}</title><link>{link}</link>{date}<description>{summary}</description></item>"


def make_feeds(folder: Path, last_day: datetime, days: int) -> None:
    rng = random.Random(7)
    with FEEDS_CSV.open(encoding="utf-8") as file:
        feeds = list(csv.DictReader(file))
    previous: dict[str, list[str]] = {}
    for offset in range(days - 1, -1, -1):
        day = last_day - timedelta(days=offset)
        target = folder / f"{day:%Y-%m-%d}"
        target.mkdir(parents=True, exist_ok=True)
        for feed in feeds:
            surge_rate = 0.25 if offset == 0 else 0.01
            count = rng.randint(6, 12)
            new = [make_article(rng, feed, day, n, rng.random() < surge_rate) for n in range(count)]
            items = new + previous.get(feed["source"], [])[:3]  # still online from yesterday
            previous[feed["source"]] = new
            xml = f"<rss version='2.0'><channel><title>{feed['source']}</title>{''.join(items)}</channel></rss>"
            (target / f"{feed['source']}.xml").write_text(xml, encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("last_day", type=lambda d: datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=timezone.utc))
    parser.add_argument("--days", type=int, default=10)
    args = parser.parse_args()
    make_feeds(args.folder, args.last_day, args.days)
