# News pipeline with Airflow, PySpark and dbt

Every day, this pipeline reads 26 English and French news feeds and shows which words are rising in the news.

![Dashboard](images/dashboard.png)

*Run of 28 December 2026 on the real feeds: 672 articles collected, 235 of them published on 27 December.*

## How it works

```mermaid
flowchart LR
    F[26 RSS feeds] --> C
    subgraph airflow["Airflow, every day at 18:00 UTC"]
        C[Collect<br/>Python] --> S[Clean<br/>PySpark]
        S --> D[Model and test<br/>dbt + DuckDB]
        D --> P[Publish<br/>Parquet]
    end
    P --> B[Streamlit dashboard]
```

## Run it

```bash
docker compose up --build
```

1. Open Airflow on http://localhost:8080, switch on `news_pipeline` and press **Trigger**.
2. Open the dashboard on http://localhost:8501. Rising words need at least two days of articles.

## Tests

```bash
pip install -r requirements.txt pytest
pytest
```

This project continues [News Trend Analysis](https://github.com/JaafarWafa/news-trend-analysis).
