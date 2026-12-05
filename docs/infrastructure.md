# Local infrastructure

The Compose stack provides PostgreSQL, Kafka, Debezium Kafka Connect, and a
single-node Spark master/worker for local development. This is a development
setup, not a production deployment.

## Start the services (Windows PowerShell)

1. Start Docker Desktop and wait until its Linux engine is ready.
2. From the repository root, create your local environment file:

   ```powershell
   Copy-Item .env.example .env
   ```

   The example password is for local development only. Replace it if needed;
   never use it outside this machine or commit `.env`.
3. Validate and start the services:

   ```powershell
   docker compose config --quiet
   docker compose up -d --build
   docker compose ps
   ```
4. Register the PostgreSQL CDC connector:

   ```powershell
   .\scripts\register-debezium-connector.ps1
   ```

   The script reads PostgreSQL settings from `.env`, registers or updates the
   connector, and fails clearly if it does not reach the `RUNNING` state.

## Verify CDC

Check connector status:

```powershell
Invoke-RestMethod http://localhost:8083/connectors/retailflow-postgres-connector/status
```

With the example `.env` values, update a seeded inventory record to produce a CDC event:

```powershell
docker compose exec postgres psql -U retailflow -d retailflow -c "UPDATE inventory SET stock_quantity = stock_quantity - 1, updated_at = NOW() WHERE product_id = 'P001' AND store_id = 'STORE_01';"
```

Read the resulting Debezium event:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic retailflow.public.inventory --from-beginning --max-messages 1
```

The PostgreSQL init script runs only when the database volume is first created.
The inventory/products tables and seed records are initialized there; the
PostgreSQL WAL is configured for logical replication for Debezium.

## Stop

```powershell
docker compose down
```

This keeps named database and Kafka volumes. `docker compose down -v` deletes
those local volumes and should only be used when intentionally resetting the
development data.
