FROM apache/spark:4.3.0-python3

USER root
RUN pip install --no-cache-dir --default-timeout=300 numpy "pandas<3.0.0" pyarrow
USER spark