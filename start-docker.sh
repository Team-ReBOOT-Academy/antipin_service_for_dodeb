#!/bin/bash
# Скрипт быстрого запуска PostgreSQL и сервиса торговой стратегии в Docker с переменными из .env
set -e

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"

./start-postgres.sh

if docker compose version >/dev/null 2>&1; then
    echo "Запуск сервиса через docker compose..."
    docker compose up -d --build trading-strategy
else
    docker network create strategy-net 2>/dev/null || true
    docker network connect strategy-net strategy-postgres 2>/dev/null || true

    echo "Останавливаем предыдущий контейнер сервиса (если был запущен)..."
    docker rm -f trading-strategy 2>/dev/null || true

    echo "Запускаем контейнер antipin_service_for_dodeb с подключением к strategy-postgres..."
    docker run -d \
        -p 8080:8080 \
        --network strategy-net \
        --env-file .env \
        -e DB_HOST=strategy-postgres \
        -e DB_PORT=5432 \
        --name trading-strategy \
        antipin_service_for_dodeb:1.0.0
fi

echo "Готово! Текущий статус контейнеров:"
docker ps --filter "name=strategy-postgres" --filter "name=trading-strategy"
