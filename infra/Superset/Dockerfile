FROM apache/superset:4.0.1

USER root
RUN apt-get update && apt-get install -y netcat-openbsd && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir psycopg2-binary redis
RUN pip install sqlalchemy-trino

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh


USER superset
ENTRYPOINT ["/entrypoint.sh"]