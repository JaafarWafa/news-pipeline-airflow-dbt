# News pipeline with Airflow, PySpark and dbt

Every day, this pipeline reads 26 English and French news feeds, cleans the articles with PySpark, models them with dbt and shows which words are rising in the news.

It continues [News Trend Analysis](https://github.com/JaafarWafa/news-trend-analysis), where the PySpark preprocessing ran by hand in a notebook. Here it is scheduled, tested and safe to run again.

![Dashboard on sample data](images/dashboard.png)

*Screenshot made with the invented sample news of `scripts/make_sample_feeds.py`.*

## How it works

```mermaid
flowchart LR
    F[26 RSS feeds] --> C
    subgraph Airflow, every day at 18:00 UTC
        C[collect_feeds<br/>Python] --> S[clean_with_spark<br/>PySpark]
        S --> D[build_models_with_dbt<br/>dbt + DuckDB]
        D --> P[publish_tables<br/>Parquet]
    end
    P --> B[Streamlit dashboard]
```

| Step | What it does | Output |
|---|---|---|
| `collect_feeds` | Downloads the feeds in parallel and keeps the articles untouched. Fails if more than half of the feeds are down. | `raw/collected_date=…/articles.jsonl` |
| `clean_with_spark` | Removes duplicates, harmonizes the dates, cleans the text and splits it into words. | `clean/collected_date=…/*.parquet` |
| `build_models_with_dbt` | Builds the tables below in DuckDB and runs the data tests. | `warehouse/news.duckdb` |
| `publish_tables` | Copies the tables for the dashboard, only if every test passed. | `published/*.parquet` |

![The DAG in Airflow](images/airflow.png)

### dbt models

```mermaid
flowchart LR
    feeds[(feeds<br/>seed)] --> dim_sources
    clean[(clean Parquet)] --> stg_articles --> fct_articles
    fct_articles --> dim_sources
    fct_articles --> fct_category_daily
    fct_articles --> fct_term_daily --> fct_trending_terms
```

`fct_articles` is incremental: each run adds only the articles it does not have yet. `fct_trending_terms` compares the share of articles that mention a word today with its share over the 7 days before.

## Run it

You need Docker. The image is about 6 GB.

```bash
docker compose up --build
```

1. Open Airflow on http://localhost:8080 and switch on `news_pipeline`.
2. Press **Trigger** to run it now, or wait for 18:00 UTC. The first automatic run can be marked *skipped*: it is for a day that has already passed, and feeds have no history.
3. Open the dashboard on http://localhost:8501. The rising words need articles from at least two days.

### Without Docker or internet

With Python 3.12 and Java 17 or 21, this runs every step on 10 days of invented news:

```bash
pip install -r requirements.txt
./scripts/demo.sh
NEWS_DATA_DIR=$PWD/data-demo streamlit run dashboard/app.py
```

### Tests

```bash
pip install pytest
pytest
```

The tests cover the collection rules, the Spark cleaning, and the full pipeline over two days with a rerun. dbt adds 16 data tests and 2 unit tests. The DAG test needs Airflow, so it is skipped without it. GitHub Actions runs everything on each push.

## Design choices

- **Every step can run again safely.** Collection merges by content hash, Spark overwrites the folder of the day, and dbt skips known articles. Airflow retries depend on this.
- **Airflow only orchestrates.** Each step is a command that also works in a terminal, in a Python environment separate from Airflow's, so their versions cannot conflict.
- **Articles without a date are kept.** In the notebook, the final `dropna()` reduced 35,402 unique articles to 23,515, mostly because the publication date was missing. Here the collection time is used and `date_is_estimated` marks those rows.
- **French accents are kept.** The notebook replaced every accented letter with a space, which cut French words into pieces.
- **DuckDB instead of a cloud warehouse.** It is free and runs anywhere. It accepts one writer at a time, so the DAG allows one run at a time and the dashboard reads the published files.

## Limits

- Spark runs on one machine. A few hundred articles a day do not need a cluster; it is used here to continue the earlier project, whose data was larger.
- Airflow runs in one container with SQLite and no login. That is fine on a laptop, not in production.
- Words are counted as written: "eclipse" and "eclipses" are two different words.
