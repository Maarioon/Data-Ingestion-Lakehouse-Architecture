FROM apache/airflow:2.10.2-python3.12

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

WORKDIR /opt/airflow/project
# Runs as the non-root airflow user from the base image.
