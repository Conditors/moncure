# Monitoring Service

Monitoring Service ведёт товары организаций, отслеживает предложения конкурентов и хранит историю их цен и доступности. Он ставит задания Collector и уведомляет Pricing при изменении конкурентных данных товара.

[Глоссарий](GLOSSARY.md) · [Архитектурные решения](docs/adr/README.md) · [Правила разработки](AGENTS.md)

## Границы ответственности

Monitoring владеет:

- товарами организаций;
- предложениями конкурентов, привязанными к одному товару;
- заданиями импорта и данными для ручного подтверждения;
- пачками обновления и отдельными заданиями по предложениям;
- текущим состоянием предложений и историей наблюдений;
- RabbitMQ Inbox и Outbox.

Account отвечает за пользователей, организации и доступ. Monitoring хранит `organization_id` в своих записях. Collector собирает данные с внешних сайтов через задания RabbitMQ, а Pricing владеет расходами и ценовыми рекомендациями.

## Сценарии

- **Импорт по URL.** Свой товар и предложение конкурента проходят сбор, предпросмотр и ручное подтверждение через сервисные методы. Подтверждение предложения записывает первое наблюдение и обновляет версию конкурентного снимка. [ADR 0004](docs/adr/0004-import-preview-and-confirmation.md)
- **Ручное обновление товара.** Один запуск создаёт пачку с одним заданием на каждое активное предложение. Входящие результаты сохраняются в заданиях. Когда пачка закрывается, Monitoring применяет успешные результаты вместе и при изменениях публикует одну новую версию снимка. [ADR 0002](docs/adr/0002-atomic-competitor-snapshot.md)
- **Плановое обновление товара.** При подтверждении предложения назначается ближайший суточный слот, если расписание ещё пустое. Сервис запускает один товар по переданному бюджету и переносит срок в транзакции создания пачки. Плановые пачки проходят проверку Circuit Breaker. [ADR 0001](docs/adr/0001-scheduled-refresh-circuit-breaker.md) · [ADR 0003](docs/adr/0003-daily-refresh-scheduling.md)

## Реализованная модель данных

Основные таблицы Monitoring

```text
products
competitor_offers
import_jobs
collection_batches
collection_jobs
price_observations
rabbitmq_inbox_events
rabbitmq_outbox_events
schedule_breaker
```

Основные инварианты

- составные внешние ключи сохраняют принадлежность товара и предложения одной организации;
- нормализованный URL предложения уникален в рамках организации и товара;
- у товара одновременно может быть только одна пачка со статусом `pending` или `processing`;
- задание обновления ссылается на пачку и предложение одного товара;
- задание создаёт не более одного наблюдения, которое относится к предложению этого задания;
- предложения отключаются через `is_active`, а не удаляются физически;
- каждая успешная проверка создаёт observation, даже если цена не изменилась.

`products.competitor_prices_version` версионирует полный конкурентный снимок товара и начинается с `0`. `competitor_offers.current_price_version` версионирует текущую цену предложения и начинается с `1`. Если цена не изменилась, несколько observations могут иметь одну версию цены.

## Сбор данных и обмен сообщениями

Запросы на сбор идут через Outbox

```text
Monitoring -> RabbitMQ -> Collector: collection.requested
```

Результаты приходят через отдельное сообщение

```text
Collector -> RabbitMQ -> Monitoring: collection.completed
```

Consumer направляет результат в обработку импорта или обновления по типу задания. Inbox защищает от повторной обработки, а регистрация сообщения и применение его результата выполняются в одной транзакции. Для временных ошибок обработки есть ретраи и DLQ. [Обмен с Collector](docs/integrations/collector.md) · [ADR 0005](docs/adr/0005-transactional-message-delivery.md)

При изменении конкурентного снимка Monitoring публикует

```text
Monitoring -> RabbitMQ -> Pricing: product.competitor_prices_updated
```

Событие содержит `organization_id`, `product_id` и `prices_version`. Публикация через RabbitMQ реализована. Pricing будет запрашивать актуальный снимок нужного товара по HTTP и использовать его для расчёта рекомендации. Первая версия HTTP-контракта находится на согласовании. [Обмен с Pricing](docs/integrations/pricing.md)

## Структура проекта

```text
src/monitoring_service/
├── api/             # FastAPI routers, dependencies, DTO и handlers
├── contracts/       # HTTP- и messaging-контракты
├── db/
│   ├── models/      # Модели SQLAlchemy
│   ├── repositories/# Реализации запросов к данным
│   └── session.py   # Async engine и фабрика сессий
├── entrypoints/     # Запуск consumer, publisher и переотправки Outbox
├── scheduler.py     # Экспериментальная выборка товаров по расписанию
├── workers/         # Обработка RabbitMQ и отправка Outbox
└── services/        # Бизнес-сценарии и управление транзакциями

alembic/             # Версионированные миграции PostgreSQL
tests/               # Модульные и интеграционные тесты
```

## Локальная база данных

Один раз создайте локальную конфигурацию:

```powershell
Copy-Item .env.example .env
```

Из каталога `deploy/` запустите PostgreSQL и примените миграции:

```powershell
docker compose up -d monitoring-db
docker compose run --rm monitoring-migrate
```

Для хост-системы PostgreSQL доступен по адресу `localhost:5434`. Контейнеры используют `monitoring-db:5432`. Имя базы и учётные данные берутся из `monitoring-service/.env`; реальный файл нельзя добавлять в Git.

Полезные проверки:

```powershell
docker compose ps monitoring-db
docker compose exec monitoring-db sh -c 'pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

Из каталога `monitoring-service/` Alembic можно запускать напрямую, используя подключение к хосту из `.env`:

```powershell
uv run alembic current
uv run alembic check
uv run alembic upgrade head
```

## Текущий этап

Экспериментальный планировщик пока только выбирает товары с наступившим сроком. Дальше нужно подключить расчёт двух бюджетов (новые и незавершённые плановые задания), создание пачек, автоматическое разрешение пробы и заполнение расписания существующим товарам. При успешной ручной пачке предстоит добавить перенос ближайшего планового срока. Принятые правила описаны в [ADR 0003](docs/adr/0003-daily-refresh-scheduling.md). Отдельно предстоит подключить HTTP-интерфейсы и проверить полный поток с реальными Collector и Pricing.
