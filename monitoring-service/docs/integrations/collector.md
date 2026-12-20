# Обмен Monitoring с Collector

Monitoring публикует `collection.requested` через Outbox. Collector возвращает `collection.completed` с идентификатором и типом задания. Consumer различает `IMPORT_JOB` и `COLLECTION_JOB`. Структура сообщений версии 1 описана в [collection.py](../../src/monitoring_service/contracts/collection.py).

[Чек-лист подключения RabbitMQ в Collector](setup/collector.md).

## Ошибки и таймауты

| Сценарий | Что сохраняет Monitoring |
| --- | --- |
| Получен `FAILED` | Код и описание из `error.code` и `error.message`. |
| При обновлении получен `SUCCESS` с заполненной валютой, отличной от `RUB` | Ошибку задания `unsupported_currency`. |
| К моменту обработки дедлайна задание обновления ещё открыто | Ошибку задания `collection_timeout`. |

Валидный ответ `SUCCESS` с `OUT_OF_STOCK` может содержать пустую цену и валюту. Он считается успешным наблюдением. Таймаут запроса Collector к площадке может прийти как результат `FAILED`. Для Circuit Breaker учитывается отсутствие обработанного результата при закрытии пачки по дедлайну.

## Открытый вопрос перед интеграцией

Согласовать с Collector каталог `error.code`. Для каждого кода зафиксировать источник, значение, условие отправки `FAILED`, правила повторных попыток и текст, который Monitoring сохраняет в `error_message`. `PRICE_NOT_FOUND` и `TIMEOUT` в тестах Monitoring служат примерами. Контракт пока допускает произвольный непустой код в пределах 50 символов.
