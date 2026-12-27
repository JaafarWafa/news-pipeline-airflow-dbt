FROM eclipse-temurin:21-jre AS java

FROM apache/airflow:3.4.1-python3.12

# Spark runs on Java.
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk

# The pipeline has its own Python environment, because Airflow pins hundreds of
# versions that would conflict with the ones dbt and Spark need.
USER root
RUN mkdir -p /opt/news-venv /opt/news/data && chown -R airflow:0 /opt/news-venv /opt/news
USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/news-venv \
    && /opt/news-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt

COPY --chown=airflow:0 . /opt/news
RUN mkdir -p /opt/news/data/warehouse

ENV NEWS_HOME=/opt/news \
    NEWS_DATA_DIR=/opt/news/data \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/news/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=False
