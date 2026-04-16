# Dockerfile
# Builds a custom Airflow image with project dependencies pre-installed.
# Reference: https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html

ARG AIRFLOW_VERSION=3.2.0
ARG PYTHON_VERSION=3.12

FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

# Copy project dependency list into the image
COPY requirements.txt /requirements.txt

# Install project dependencies on top of the official Airflow image
RUN pip install --no-cache-dir -r /requirements.txt
