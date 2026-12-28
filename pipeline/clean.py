"""Step 2: clean the articles of one or more days with PySpark.

    python -m pipeline.clean 2026-12-27

Comes from the preprocessing notebook of the News Trend Analysis project:
deduplication, missing values, date harmonization, text cleaning, tokens.
"""

import argparse

from pyspark.ml.feature import StopWordsRemover
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from pipeline.paths import clean_dir, raw_file

RAW_SCHEMA = StructType(
    [
        StructField(name, StringType())
        for name in (
            "content_hash", "source", "category", "language", "title",
            "summary", "link", "published", "collected_at",
        )
    ]
)  # fmt: skip

# Pieces left when "don't" or "aujourd'hui" lose their apostrophe,
# words that describe the feed rather than the news, and numbers in letters.
EXTRA_STOPWORDS = [
    "don", "doesn", "didn", "isn", "aren", "wasn", "won", "aujourd", "hui",
    "says", "said", "new", "news", "live", "video", "read", "more", "continue", "reading",
    "les", "des", "une", "est", "sont", "plus", "après", "avant", "selon", "comme", "cette",
    "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten",
    "deux", "trois", "quatre", "cinq", "sept", "huit", "neuf", "dix",
]  # fmt: skip

# Days and months follow the calendar, not the news. "march" and "mars" stay,
# because they are also a protest and a planet.
CALENDAR_STOPWORDS = [
    "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday",
    "lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche",
    "january", "february", "april", "may", "june", "july", "august",
    "september", "october", "november", "december",
    "janvier", "février", "avril", "mai", "juin", "juillet", "août",
    "septembre", "octobre", "novembre", "décembre",
    "today", "yesterday", "tomorrow", "tonight", "hier", "demain",
]  # fmt: skip


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("news-clean")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        # A few thousand rows a day do not need the default 200 partitions.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def parse_published(column: str) -> F.Column:
    """Read both date formats found in feeds. Anything else becomes null."""
    # "Sun, 27 Dec 2026 18:00:00 GMT": Spark cannot parse day names or "GMT".
    rfc = F.regexp_replace(F.col(column), r"^\s*[A-Za-z]{3},\s*", "")
    rfc = F.regexp_replace(rfc, r"\s(GMT|UTC|UT|Z)$", " +0000")
    rfc = F.regexp_replace(rfc, r"\sEST$", " -0500")
    rfc = F.regexp_replace(rfc, r"\sEDT$", " -0400")
    return F.coalesce(
        F.try_to_timestamp(rfc, F.lit("d MMM yyyy HH:mm:ss Z")),
        F.col(column).try_cast("timestamp"),  # 2026-12-27T18:00:00+01:00
    )


def clean(raw: DataFrame) -> DataFrame:
    df = raw.dropDuplicates(["content_hash"]).withColumn("collected_at", F.col("collected_at").cast("timestamp"))

    # The notebook ended with dropna(), which removed every article that came
    # without a date. Here the collection time replaces a missing or unreadable
    # date, and date_is_estimated keeps track of it.
    published = parse_published("published")
    is_usable = published.isNotNull() & (published <= F.col("collected_at") + F.expr("INTERVAL 1 DAY"))
    df = df.withColumn("date_is_estimated", ~F.coalesce(is_usable, F.lit(False))).withColumn(
        "published_at", F.when(is_usable, published).otherwise(F.col("collected_at"))
    )

    # \p{L} means "any letter", so French accents survive the cleaning.
    text = F.concat_ws(" ", "title", "summary")
    text = F.regexp_replace(text, r"<[^>]+>|&[#\w]+;|https?://\S+", " ")
    text = F.regexp_replace(F.lower(text), r"[^\p{L}\p{N}]+", " ")
    df = df.withColumn("text_clean", F.trim(text)).withColumn("words", F.split("text_clean", " "))

    stopwords = (
        StopWordsRemover.loadDefaultStopWords("english")
        + StopWordsRemover.loadDefaultStopWords("french")
        + EXTRA_STOPWORDS
        + CALENDAR_STOPWORDS
    )
    remover = StopWordsRemover(inputCol="words", outputCol="kept", stopWords=stopwords)
    df = remover.transform(df).withColumn(
        "tokens", F.filter("kept", lambda word: (F.length(word) >= 3) & ~word.rlike(r"^\p{N}+$"))
    )

    return df.select(
        "content_hash", "source", "category", "language", "title", "link",
        "published_at", "date_is_estimated", "collected_at", "text_clean", "tokens",
    )  # fmt: skip


def run(spark: SparkSession, run_date: str) -> None:
    raw = spark.read.schema(RAW_SCHEMA).json(str(raw_file(run_date)))
    cleaned = clean(raw).cache()
    if cleaned.isEmpty():
        raise SystemExit(f"No articles to clean for {run_date}")
    # Overwriting the folder of the day makes the step safe to run again.
    cleaned.coalesce(1).write.mode("overwrite").parquet(str(clean_dir(run_date)))
    estimated = cleaned.filter("date_is_estimated").count()
    print(f"{run_date}: {cleaned.count()} clean articles, {estimated} with an estimated date")
    cleaned.unpersist()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dates", nargs="+")
    dates = parser.parse_args().run_dates
    session = get_spark()
    try:
        for date in dates:
            run(session, date)
    finally:
        session.stop()
