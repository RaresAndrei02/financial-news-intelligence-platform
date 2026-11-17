FROM apache/airflow:3.3.1

RUN pip install --no-cache-dir "elasticsearch==8.17.0"
