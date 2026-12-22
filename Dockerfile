FROM apache/airflow:2.9.3-python3.11

USER root
RUN mkdir -p /opt/airflow/data/bronze && chown -R airflow:root /opt/airflow/data && chmod -R 775 /opt/airflow/data

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
