#!/bin/bash
# Скрипт запуска локальной БД PostgreSQL 16 в Docker (с поддержкой docker compose, bridge и host-сети)
set -e

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"

if [ -f .env ]; then
    set -a
    # shellcheck disable=SC1091
    source .env
    set +a
fi

DB_PORT="${DB_PORT:-5433}"
POSTGRES_DB="${POSTGRES_DB:-strategy_db}"
POSTGRES_USER="${POSTGRES_USER:-strategy_user}"
POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-strategy_pass}"

if docker compose version >/dev/null 2>&1; then
    echo "Запуск PostgreSQL через docker compose..."
    docker compose up -d postgres
elif command -v docker-compose >/dev/null 2>&1; then
    echo "Запуск PostgreSQL через docker-compose..."
    docker-compose up -d postgres
else
    echo "Запуск контейнера strategy-postgres (postgres:16-alpine) на порту ${DB_PORT}..."
    if docker ps -a --format '{{.Names}}' | grep -qx 'strategy-postgres'; then
        docker start strategy-postgres
    else
        docker volume create strategy_postgres_data >/dev/null
        if ! docker run -d \
            --name strategy-postgres \
            --restart unless-stopped \
            -e POSTGRES_DB="$POSTGRES_DB" \
            -e POSTGRES_USER="$POSTGRES_USER" \
            -e POSTGRES_PASSWORD="$POSTGRES_PASSWORD" \
            -p "${DB_PORT}:5432" \
            -v strategy_postgres_data:/var/lib/postgresql/data \
            postgres:16-alpine 2>/dev/null; then
            echo "Bridge-сеть недоступна до перезагрузки ядра, используем --network=host на порту ${DB_PORT}..."
            docker rm -f strategy-postgres 2>/dev/null || true
            docker run -d \
                --name strategy-postgres \
                --network host \
                --restart unless-stopped \
                -e POSTGRES_DB="$POSTGRES_DB" \
                -e POSTGRES_USER="$POSTGRES_USER" \
                -e POSTGRES_PASSWORD="$POSTGRES_PASSWORD" \
                -e PGPORT="$DB_PORT" \
                -v strategy_postgres_data:/var/lib/postgresql/data \
                postgres:16-alpine -p "$DB_PORT"
        fi
    fi
fi

echo "Ожидание готовности PostgreSQL на порту ${DB_PORT}..."
for _ in {1..20}; do
    if docker exec strategy-postgres pg_isready -h localhost -p "$DB_PORT" -U "$POSTGRES_USER" -d "$POSTGRES_DB" >/dev/null 2>&1 \
       || docker exec strategy-postgres pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB" >/dev/null 2>&1; then
        echo "PostgreSQL готов к работе (localhost:${DB_PORT}/${POSTGRES_DB})!"
        exit 0
    fi
    sleep 1
done

echo "Контейнер запущен, проверьте логи: docker logs strategy-postgres"
