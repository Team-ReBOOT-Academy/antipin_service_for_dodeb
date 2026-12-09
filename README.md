# antipin_service_for_dodeb

Микросервис торговой стратегии для учебной платформы Teacher Trading Platform.

* **Автор:** Антипин Александр Алексеевич
* **Репозиторий:** `antipin_service_for_dodeb`
* **Идентификатор аккаунта (`accountId`):** `antipin-aa`
* **Отображаемое имя (`accountName`):** `Антипин Александр`
* **Учебная группа (`groupId`):** `МПБ-401`
* **Имя сервиса (`serviceName`):** `antipin_service_for_dodeb`
* **Версия сервиса:** `1.0.0`
* **Выбранная стратегия:** `rsi-reversal` (RSI Reversal Strategy)
* **Архитектурная документация:** [Проектный документ с контекстной и компонентной схемами (docs/project-description.md)](docs/project-description.md)
* **Аналитика (Практика 3):** [Сценарии использования (docs/use-cases.md)](docs/use-cases.md) | [Требования, ограничения и риски (docs/requirements.md)](docs/requirements.md)
* **Управление задачами и план работ:** [План задач (docs/tasks-plan.md)](docs/tasks-plan.md) | [GitHub Projects Board](https://github.com/Team-ReBOOT-Academy/antipin_service_for_dodeb/projects)

---

## Описание проекта
Сервис предназначен для автономной алгоритмической обработки рыночных данных, поступающих от платформы преподавателя через шину сообщений Apache Kafka. Сервис анализирует поток закрытых свечей, рассчитывает технические индикаторы и формирует торговые рекомендации (`BUY`, `SELL`, `HOLD`), а также отслеживает состояние внутренних компонентов через эндпоинт проверки здоровья.

---

## Требования к окружению
Для сборки и запуска сервиса необходим один из следующих вариантов:
1. **Вариант 1 (рекомендуемый):** Docker (Docker Engine или Docker Desktop).
2. **Вариант 2:** Java Development Kit (JDK) версии 21 или выше. Предустановка Maven не требуется (используется встроенный Maven Wrapper `./mvnw`).

---

## Переменные окружения
Настройки задаются через переменные окружения (шаблон доступен в файле `.env.example`):

| Переменная | Значение по умолчанию | Описание |
| :--- | :--- | :--- |
| `PORT` | `8080` | Порт встроенного веб-сервера |
| `SERVICE_NAME` | `antipin_service_for_dodeb` | Уникальное имя сервиса в платформе |
| `APP_VERSION` | `1.0.0` | Версия сервиса в формате SemVer |
| `DB_HOST` | `localhost` | Хост PostgreSQL (`postgres` внутри Docker Compose) |
| `DB_PORT` | `5433` | Порт PostgreSQL |
| `POSTGRES_DB` | `strategy_db` | Имя базы данных PostgreSQL |
| `POSTGRES_USER` | `strategy_user` | Пользователь PostgreSQL |
| `POSTGRES_PASSWORD` | `strategy_pass` | Пароль пользователя PostgreSQL |

---

## Сборка и запуск

### 1. Запуск PostgreSQL и сервиса через Docker Compose / скрипты

Поднять только локальную БД PostgreSQL (для запуска сервиса из IDE или через `./mvnw`):
```bash
docker compose up -d postgres
# либо универсальным скриптом:
./start-postgres.sh
```

Полная сборка и запуск сервиса вместе с PostgreSQL в Docker:
```bash
docker compose up -d --build
# либо:
docker build -t antipin_service_for_dodeb:1.0.0 .
./start-docker.sh
```

Остановка контейнера (поддерживается Graceful Shutdown):
```bash
docker stop trading-strategy
```

---

### 2. Локальная сборка и запуск через Maven Wrapper

Запуск тестов:
```bash
./mvnw test
```

Сборка исполняемого JAR-файла:
```bash
./mvnw clean package -DskipTests
```

Запуск сервиса:
```bash
java -jar target/antipin_service_for_dodeb-1.0.0.jar
```
*(либо напрямую: `./mvnw spring-boot:run`)*

---

## Проверка состояния (Health Check)

Сервис предоставляет публичный эндпоинт проверки доступности без авторизации:
- **Метод:** `GET`
- **URL:** `http://localhost:8080/health`

### Пример запроса через curl:
```bash
curl -i http://localhost:8080/health
```

### Ожидаемый ответ (HTTP 200 OK):
```json
{
  "status": "UP",
  "service": "antipin_service_for_dodeb",
  "version": "1.0.0",
  "components": {}
}
```
