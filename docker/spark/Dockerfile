FROM apache/spark:4.0.1-python3

USER root
COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements-spark.txt
RUN mkdir -p /tmp/spark-home/.ivy2.5.2/cache && chown -R spark:spark /tmp/spark-home
WORKDIR /opt/smartstock
ENV HOME=/tmp/spark-home
ENV PYTHONPATH=/opt/smartstock/src
ENV PYSPARK_PYTHON=python3
USER spark
