# PostgreSQL CDC ingestion

Debezium publishes changes from both PostgreSQL tables to
`retailflow.public.products` and `retailflow.public.inventory`. This Spark
Structured Streaming job consumes both topics and stores the original Debezium
JSON, before/after records, operation, Kafka offsets, and source metadata in
Delta Bronze.

## End-to-end smoke test (Windows PowerShell)

Register/check the connector, then process its available snapshot and changes:

```powershell
.\scripts\register-debezium-connector.ps1
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/spark-ivy --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.executor.instances=1 --conf spark.executor.cores=2 --conf spark.executor.memory=2g /opt/spark/work/scripts/ingest_inventory_cdc.py --once
```

The job reports the number of captured records and invalid JSON events. The
Bronze table is `/opt/spark/work/lakehouse/bronze/postgres_cdc`; its checkpoint
is `/opt/spark/work/lakehouse/checkpoints/postgres_cdc` in the persistent
`spark_lakehouse` Docker volume.

For ongoing capture, omit `--once`. Keep the checkpoint to resume from committed
Kafka offsets. Both product catalog and inventory changes remain distinguishable
through `source_table` and the original `kafka_topic`.
