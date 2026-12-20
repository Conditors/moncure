# Документация разработки и запуска

## Подготовка окружения

Для запуска стенда нужен Docker с плагином Compose. Для работы с Python-кодом на хосте нужны Python 3.13+ и `uv`.

Из корня репозитория создай локальные файлы конфигурации, если их ещё нет.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
if (-not (Test-Path monitoring-service/.env)) {
    Copy-Item monitoring-service/.env.example monitoring-service/.env
}
```

Compose читает настройки RabbitMQ из корневого `.env`, а настройки Monitoring и его базы — из `monitoring-service/.env`. Если меняешь пользователя, пароль, vhost или внешний порт RabbitMQ, укажи соответствующие значения и в настройках подключения Monitoring. Для запуска воркеров в контейнерах Compose задаёт внутренние адреса самостоятельно. Локальные `.env` содержат учётные данные, поэтому в Git добавляй только шаблоны `.env.example`.

## Запуск локального стенда

Из корня репозитория выполни команды ниже.

```powershell
cd deploy
docker compose config --services
docker compose up -d --build
docker compose ps -a
```

Текущий [Compose](deploy/docker-compose.yml) запускает RabbitMQ, PostgreSQL Monitoring, миграции Alembic, publisher и consumer Monitoring. `monitoring-migrate` выполняется один раз при запуске и должен завершиться с кодом `0`. После успешных миграций и проверки RabbitMQ запускаются оба воркера. Подключение Account, Collector и Pricing к этому стенду предстоит завершить.

| Компонент | Доступ с хоста |
| --- | --- |
| PostgreSQL Monitoring | `localhost:5434` |
| RabbitMQ | `localhost:5672` по умолчанию. Внешний порт задаёт `RABBITMQ_PORT` в корневом `.env`. |
| RabbitMQ Management | [localhost:15672](http://localhost:15672). Пользователь и пароль берутся из корневого `.env`. |

В каталоге `deploy/` можно посмотреть логи и остановить стенд с сохранением данных в Docker volumes.

```powershell
docker compose logs --tail 50 monitoring-migrate monitoring-producer monitoring-consumer
docker compose stop
```

## Документация сервисов

- [Account](account-service/ACCOUNT.md) — пользователи, организации и доступ.
- [Collector](collector-service/COLLECTOR.md) — сбор и нормализация данных внешних источников.
- [Monitoring](monitoring-service/MONITORING.md) — импорт, обновление и история конкурентных данных. [Команды проверки и правила миграций](monitoring-service/AGENTS.md#миграции-и-проверки).
- [Pricing](pricing-service/PRICING.md) — расходы и расчёт ценовых рекомендаций.
