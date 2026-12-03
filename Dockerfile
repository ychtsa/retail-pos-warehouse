FROM apache/airflow:3.4.0-python3.12
COPY requirements.txt /tmp/retail-requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.4.0" -r /tmp/retail-requirements.txt
WORKDIR /opt/retail
COPY retail retail
COPY dags /opt/airflow/dags
COPY tests tests
COPY scripts scripts
ENV PYTHONPATH=/opt/retail
