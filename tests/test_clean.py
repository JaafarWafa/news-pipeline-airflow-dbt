from datetime import datetime

import pytest

from pipeline.clean import RAW_SCHEMA, clean, get_spark


@pytest.fixture(scope="module")
def spark():
    session = get_spark()
    yield session
    session.stop()


def clean_one(spark, **values):
    article = {
        "content_hash": "a", "source": "BBC_World", "category": "world", "language": "en",
        "title": "Title", "collected_at": "2026-12-27T18:00:00+00:00",
    } | values  # fmt: skip
    rows = clean(spark.createDataFrame([article], RAW_SCHEMA)).collect()
    assert len(rows) == 1
    return rows[0]


@pytest.mark.parametrize(
    "published, expected",
    [
        ("Sun, 27 Dec 2026 10:00:00 GMT", datetime(2026, 12, 27, 10)),
        ("Sun, 27 Dec 2026 10:00:00 +0100", datetime(2026, 12, 27, 9)),
        ("Sun, 27 Dec 2026 10:00:00 EST", datetime(2026, 12, 27, 15)),
        ("2026-12-27T10:00:00+01:00", datetime(2026, 12, 27, 9)),
    ],
)
def test_both_date_formats_are_read(spark, published, expected):
    row = clean_one(spark, published=published)
    assert row.published_at == expected
    assert row.date_is_estimated is False


@pytest.mark.parametrize("published", [None, "yesterday evening", "Fri, 27 Dec 2030 10:00:00 GMT"])
def test_unusable_date_keeps_the_article_with_the_collection_time(spark, published):
    row = clean_one(spark, published=published)
    assert row.published_at == datetime(2026, 12, 27, 18)
    assert row.date_is_estimated is True


def test_tokens_keep_accents_and_drop_html_numbers_and_stopwords(spark):
    row = clean_one(spark, title="L'économie de 2026", summary="<p>The <b>budget</b>&nbsp;à Genève</p>")
    assert row.tokens == ["économie", "budget", "genève"]


def test_numbers_in_letters_are_not_trend_words(spark):
    assert clean_one(spark, title="Two storms hit trois villes").tokens == ["storms", "hit", "villes"]


def test_days_and_months_are_not_trend_words(spark):
    row = clean_one(spark, title="Concert on Sunday 27 December", summary="Un concert samedi 26 décembre")
    assert row.tokens == ["concert", "concert"]


def test_duplicate_hash_is_removed(spark):
    article = {"content_hash": "a", "title": "Title", "collected_at": "2026-12-27T18:00:00+00:00"}
    assert clean(spark.createDataFrame([article, article], RAW_SCHEMA)).count() == 1
