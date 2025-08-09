FROM apache/airflow:2.10.0

USER root

COPY requirements.txt requirements.txt

USER ${AIRFLOW_UID}

RUN pip install --no-cache-dir -r requirements.txt
