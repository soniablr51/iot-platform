FROM apache/airflow:2.9.0

RUN pip install --no-cache-dir pymongo==4.6.3 pandas==2.2.1 pyarrow==15.0.2

COPY --chown=airflow:root dags/ /opt/airflow/dags/