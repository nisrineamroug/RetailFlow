FROM apache/spark:3.5.3

USER root
COPY requirements-quality.txt /tmp/requirements-quality.txt
RUN pip3 install --no-cache-dir --retries 10 --timeout 120 -r /tmp/requirements-quality.txt
RUN pip3 install --no-cache-dir 'packaging<25' 'python-dateutil<3'
COPY scripts/ /opt/spark/work/scripts/
COPY online_retail_II.xlsx /opt/spark/work/input/online_retail_II.xlsx
RUN mkdir -p /opt/spark/work/lakehouse && chown -R spark:spark /opt/spark/work/lakehouse
USER spark
