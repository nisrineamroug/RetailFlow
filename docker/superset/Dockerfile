FROM apache/superset:4.1.1

# The upstream 4.1 image ships without database drivers. RetailFlow's
# dashboard reads the PostgreSQL `analytics` schema, so add psycopg2.
USER root
RUN pip install --no-cache-dir 'psycopg2-binary==2.9.10'
COPY superset/bootstrap_dashboard.py /app/retailflow/bootstrap_dashboard.py
USER superset
