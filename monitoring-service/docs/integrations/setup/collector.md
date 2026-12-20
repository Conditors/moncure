# Подключение RabbitMQ в Collector

Ответственный за подключение — Елисей. Форматы сообщений и обработка ошибок описаны в [интеграции Monitoring с Collector](../collector.md).

## Готовые функции

За основу возьми `declare_collections_exchange()`, `declare_collection_requested_queue()` и `bind_collection_requested()` из [топологии Monitoring](../../../src/monitoring_service/rabbitmq/topology/collections.py). Они объявляют основной exchange, входящую очередь Collector и привязку для новых команд. Там же есть пример retry и DLQ для входящих результатов **Monitoring**, который можно использовать при реализации очередей **Collector**.

## Что подключить

При старте consumer Collector, до начала чтения, объяви exchange, очереди и привязки. Для общих exchange используй `direct` и `durable=True`.

| Назначение | Exchange | Очередь | Ключи привязки |
| --- | --- | --- | --- |
| Новая команда и возврат после задержки | `collections.commands` | `collector.collection.requested` | `collection.requested`, `collection.requested.redelivery` |
| Повторная попытка | `collection.commands.retry` | `collector.collection.requested.retry` | `collection.requested.retry` |
| Окончательный отказ | `collection.commands.dlx` | `collector.collection.requested.dlq` | `collection.requested.dead` |

- Для основной очереди задай `x-dead-letter-exchange=collection.commands.dlx` и `x-dead-letter-routing-key=collection.requested.dead`.
- Для retry-очереди задай `x-message-ttl=5000`, `x-dead-letter-exchange=collections.commands` и `x-dead-letter-routing-key=collection.requested.redelivery`.
- При временной ошибке опубликуй копию сообщения с тем же `message_id` и увеличенным счётчиком попыток. Подтверди исходное сообщение после подтверждения публикации брокером. При окончательном отказе или исчерпании попыток вызови `reject(requeue=False)`.
- Результат сбора опубликуй в `collections.commands` по ключу `collection.completed`. Его входящую очередь, retry и DLQ объявляет Monitoring.

## Как проверить локально

1. Используй чистый тестовый vhost или новый экземпляр RabbitMQ. Существующая очередь `collector.collection.requested`, объявленная Monitoring без DLX, сохраняет старые аргументы при обычном перезапуске локального Compose.
2. Запусти consumer Collector с новой топологией и Monitoring с отключённым временным объявлением этой очереди и её привязки. Monitoring продолжает объявлять общий exchange `collections.commands`.
3. Проверь обычный сбор. Команда доходит до Collector, а `collection.completed` — до Monitoring.
4. Проверь временную и окончательную ошибки. После пяти секунд в retry-очереди команда снова доступна Collector. После окончательного отказа сообщение оказывается в `collector.collection.requested.dlq`.

После успешного прогона уберите временные вызовы `declare_collection_requested_queue()` и `bind_collection_requested()` из [publisher Monitoring](../../../src/monitoring_service/entrypoints/publisher.py). Убедись, что оба сервиса используют один тестовый vhost и Collector объявил очередь до отправки первой команды.
