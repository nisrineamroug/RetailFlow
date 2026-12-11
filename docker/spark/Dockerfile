FROM apache/spark:3.5.3

USER root
COPY requirements-quality.txt /tmp/requirements-quality.txt
RUN pip3 install --no-cache-dir --retries 10 --timeout 120 -r /tmp/requirements-quality.txt
RUN pip3 install --no-cache-dir 'packaging<25' 'python-dateutil<3'
RUN pip3 install --no-cache-dir 'kafka-python==2.0.2'
RUN pip3 install --no-cache-dir 'psycopg2-binary==2.9.10'
# Pre-resolve every Spark package the jobs use into the Ivy cache they share
# (spark.jars.ivy=/tmp/spark-ivy). Without this, each container started by
# Airflow downloads ~200 MB of jars from Maven Central before it can run.
RUN printf '' > /tmp/warm_ivy_cache.py \
    && /opt/spark/bin/spark-submit --master 'local[1]' \
        --conf spark.jars.ivy=/tmp/spark-ivy \
        --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.5 \
        /tmp/warm_ivy_cache.py \
    && rm /tmp/warm_ivy_cache.py \
    && chown -R spark:spark /tmp/spark-ivy
COPY scripts/ /opt/spark/work/scripts/
COPY tests/ /opt/spark/work/tests/
COPY online_retail_II.xlsx /opt/spark/work/input/online_retail_II.xlsx
RUN mkdir -p /opt/spark/work/lakehouse && chown -R spark:spark /opt/spark/work/lakehouse
USER spark
