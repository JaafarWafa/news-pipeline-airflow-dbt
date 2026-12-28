"""News trends dashboard. Reads only the published Parquet files."""

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.paths import published_dir

BLUE = "#257de0"

st.set_page_config(page_title="News trends", layout="wide")


def load(table: str) -> pd.DataFrame:
    return pd.read_parquet(published_dir() / f"{table}.parquet")


def style(figure, x_title: str, height: int = 420):
    if figure.data[0].type == "bar":
        figure.update_traces(textposition="outside", textangle=0, cliponaxis=False)
    figure.update_layout(
        height=height, margin={"l": 0, "r": 30, "t": 10, "b": 0}, xaxis_title=x_title, yaxis_title=None, bargap=0.35
    )
    return figure


st.title("News trends")

if not (published_dir() / "fct_trending_terms.parquet").exists():
    st.info("Nothing published yet. Run the news_pipeline DAG in Airflow, then reload this page.")
    st.stop()

trending, terms = load("fct_trending_terms"), load("fct_term_daily")
categories, sources = load("fct_category_daily"), load("dim_sources")

days = sorted(pd.to_datetime(categories["published_date"]).dt.date.unique(), reverse=True)
daily_totals = categories.groupby(pd.to_datetime(categories["published_date"]).dt.date)["article_count"].sum()
# Open on the latest day with enough articles, not on one that has just begun.
default_day = next((i for i, d in enumerate(days[:30]) if daily_totals[d] >= 50), 0)
day = st.selectbox("Day", days[:30], index=default_day, width=200)


def on_day(frame: pd.DataFrame) -> pd.DataFrame:
    return frame[pd.to_datetime(frame["published_date"]).dt.date == day]


left, middle, right = st.columns(3)
left.metric("Articles published that day", int(on_day(categories)["article_count"].sum()))
middle.metric("Articles in total", int(categories["article_count"].sum()))
right.metric("Feeds with articles", f"{(sources['article_count'] > 0).sum()} of {len(sources)}")

top = on_day(trending).query("lift > 1").nlargest(12, "lift")
trend_column, category_column = st.columns([3, 2], gap="large")

with trend_column:
    st.subheader("Words rising the most")
    if top.empty:
        st.write("Not enough articles to compare. Trends need at least 50 articles that day and some from the 7 days before.")
    else:
        figure = px.bar(
            top.sort_values("lift"), x="lift", y="term", orientation="h", text_auto=".1f",
            hover_data=["article_count", "source_count"], color_discrete_sequence=[BLUE],
        )  # fmt: skip
        st.plotly_chart(style(figure, "Times more present than in the 7 days before"))

with category_column:
    st.subheader("Articles by category")
    figure = px.bar(
        on_day(categories).sort_values("article_count"), x="article_count", y="category",
        orientation="h", text_auto=True, color_discrete_sequence=[BLUE],
    )  # fmt: skip
    st.plotly_chart(style(figure, "Articles"))

st.subheader("Follow a word")
default = top["term"].iloc[0] if not top.empty else ""
word = st.text_input("Word", default, key=f"word-{day}", width=300).strip().lower()
totals = terms.groupby("published_date")["total_articles"].first().sort_index().tail(30)
counts = terms[terms["term"] == word].set_index("published_date")["article_count"]
history = (100 * counts.reindex(totals.index).fillna(0) / totals).rename("share").reset_index()
figure = px.line(history, x="published_date", y="share", markers=True, color_discrete_sequence=[BLUE])
figure.update_traces(line_width=2, marker_size=8)
figure.update_yaxes(ticksuffix="%", rangemode="tozero")
st.plotly_chart(style(figure, f"Share of the articles that mention “{word}”", 300))

with st.expander("Tables behind the charts"):
    st.dataframe(on_day(trending).sort_values("lift", ascending=False), hide_index=True)
    st.dataframe(sources.sort_values("article_count"), hide_index=True)
