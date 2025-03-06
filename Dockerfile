FROM apache/airflow:2.7.1-python3.9

USER root
RUN apt-get update \
  && apt-get install -y --no-install-recommends \
         vim \
         git \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

USER airflow

# Copy requirements first for better caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Install dbt
RUN pip install --no-cache-dir \
    dbt-duckdb==1.5.2 \
    dbt-core==1.5.2
