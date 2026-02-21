FROM apache/airflow:slim-3.1.7-python3.13

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY dags/ ${AIRFLOW_HOME}/dags/
