# Dockerfile
# Builds a custom Airflow image with project dependencies pre-installed.
# Reference: https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html

FROM apache/airflow:2.9.1

# Copy dependency list into the image
COPY requirements.txt /requirements.txt

# Install dependencies as the airflow user (do not use root)
RUN pip install --no-cache-dir -r /requirements.txt
