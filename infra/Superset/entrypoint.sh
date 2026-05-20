#!/bin/bash
set -e

if [ -n "$DATABASE_HOST" ]; then
    echo "Waiting for PostgreSQL at $DATABASE_HOST:$DATABASE_PORT..."
    while ! nc -z "$DATABASE_HOST" "$DATABASE_PORT"; do
        sleep 1
    done
    echo "PostgreSQL is ready."
fi

if [ -n "$REDIS_HOST" ]; then
    echo "Waiting for Redis at $REDIS_HOST:$REDIS_PORT..."
    while ! nc -z "$REDIS_HOST" "$REDIS_PORT"; do
        sleep 1
    done
    echo "Redis is ready."
fi

INIT_FLAG="/app/superset_home/.init_done"
if [ ! -f "$INIT_FLAG" ]; then
    echo "Initializing Superset database..."
    superset db upgrade
    echo "Creating admin user (admin/admin)..."
    # 👇 Явные аргументы — никакого интерактива
    superset fab create-admin \
        --username admin \
        --firstname Admin \
        --lastname User \
        --email admin@example.com \
        --password admin
    echo "Initializing Superset..."
    superset init
    touch "$INIT_FLAG"
    echo "Initialization completed."
else
    echo "Superset already initialized. Skipping init."
fi

exec superset run -p 8088 --host 0.0.0.0 --with-threads --reload --debugger