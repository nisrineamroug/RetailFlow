import json
import logging
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


CONNECTOR_NAME = "retailflow-postgres-connector"


def request_json(url: str, method: str = "GET", payload=None):
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    request = Request(
        url,
        data=body,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=10) as response:
        response_body = response.read()
        return json.loads(response_body) if response_body else None


def connector_config() -> dict:
    required = ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD")
    missing = [key for key in required if not os.environ.get(key)]
    if missing:
        raise RuntimeError(f"Missing database environment variables: {missing}")

    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": os.environ["POSTGRES_USER"],
        "database.password": os.environ["POSTGRES_PASSWORD"],
        "database.dbname": os.environ["POSTGRES_DB"],
        "topic.prefix": "retailflow",
        "plugin.name": "pgoutput",
        "slot.name": "retailflow_slot",
        "publication.name": "retailflow_publication",
        "publication.autocreate.mode": "filtered",
        "table.include.list": "public.products,public.inventory",
        "snapshot.mode": "initial",
        "tombstones.on.delete": "false",
    }


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    connect_url = os.environ.get("CONNECT_URL", "http://connect:8083").rstrip("/")
    config = connector_config()

    for attempt in range(60):
        try:
            connectors = request_json(f"{connect_url}/connectors")
            break
        except (HTTPError, URLError, TimeoutError, OSError):
            if attempt == 59:
                raise RuntimeError("Kafka Connect did not become ready after 120 seconds")
            time.sleep(2)

    if CONNECTOR_NAME in connectors:
        request_json(
            f"{connect_url}/connectors/{CONNECTOR_NAME}/config",
            method="PUT",
            payload=config,
        )
        logging.info("Updated Debezium connector configuration.")
    else:
        try:
            request_json(
                f"{connect_url}/connectors",
                method="POST",
                payload={"name": CONNECTOR_NAME, "config": config},
            )
        except HTTPError as error:
            if error.code != 409:
                raise
        logging.info("Registered Debezium connector.")

    for attempt in range(60):
        status = request_json(
            f"{connect_url}/connectors/{CONNECTOR_NAME}/status"
        )
        state = status["connector"]["state"]
        tasks = status.get("tasks", [])
        if state == "FAILED" or any(task["state"] == "FAILED" for task in tasks):
            raise RuntimeError(
                "Debezium connector failed: "
                + json.dumps(status, sort_keys=True)
            )
        if state == "RUNNING" and tasks and all(
            task["state"] == "RUNNING" for task in tasks
        ):
            logging.info("Debezium connector and task are RUNNING.")
            return 0
        if attempt == 59:
            raise RuntimeError(
                f"Debezium connector did not become RUNNING: {status}"
            )
        time.sleep(2)

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
