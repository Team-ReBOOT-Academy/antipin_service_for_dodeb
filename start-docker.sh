#!/bin/bash
# Скрипт быстрого запуска сервиса в Docker с автоматическим подхватом .env
set -e

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"

echo "Останавливаем предыдущий контейнер (если был запущен)..."
docker rm -f trading-strategy 2>/dev/null || true

echo "Запускаем контейнер antipin_service_for_dodeb с файлом .env..."
docker run -d -p 8080:8080 --env-file .env --name trading-strategy antipin_service_for_dodeb:1.0.0

echo "Готово! Текущий статус контейнера:"
docker ps | grep trading-strategy
