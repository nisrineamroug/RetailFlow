FROM apache/airflow:2.10.5-python3.11

# The official image already bundles apache-airflow-providers-docker (4.0.0,
# the version pinned by the Airflow 2.10.5 constraints file). Installing a
# newer provider conflicts with those constraints, so only verify it exists.
RUN python -c "import airflow.providers.docker.operators.docker"
