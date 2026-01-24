FROM apache/airflow:2.8.1-python3.11

USER root

RUN apt-get update \
  && apt-get install -y --no-install-recommends \
         build-essential \
         gcc \
         g++ \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

USER airflow

# Copia e instala dependências do requirements e plugin code-editor do repo
COPY docker/airflow/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.8.1/constraints-3.11.txt"
