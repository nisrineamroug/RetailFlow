#!/usr/bin/env bash
set -euo pipefail

airflow db migrate

if airflow users list --output json | grep -Fq "\"${AIRFLOW_ADMIN_USERNAME}\""; then
    echo "Airflow administrator ${AIRFLOW_ADMIN_USERNAME} already exists."
else
    airflow users create \
        --username "${AIRFLOW_ADMIN_USERNAME}" \
        --firstname Khadija \
        --lastname Admin \
        --role Admin \
        --email "${AIRFLOW_ADMIN_EMAIL}" \
        --password "${AIRFLOW_ADMIN_PASSWORD}"
fi
