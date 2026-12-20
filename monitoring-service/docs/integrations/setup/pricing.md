# Подключение RabbitMQ в Pricing

Ответственный за подключение — Руслан. Назначение события и статус HTTP-контракта описаны в [интеграции Monitoring с Pricing](../pricing.md).

## Готовые функции

За основу возьми `declare_prices_update_exchange()`, `declare_prices_update_queue()` и `bind_prices_update_queue()` из [топологии Monitoring](../../../src/monitoring_service/rabbitmq/topology/competitor_prices_updated.py). Они задают основную топологию.

| Элемент | Значение |
| --- | --- |
| Exchange | `prices.update.commands`, `direct`, `durable=True` |
| Входящая очередь Pricing | `pricing.competitor_prices_updated`, `durable=True` |
| Ключ маршрутизации | `product.competitor_prices_updated` |

## Что подключить

- При старте consumer Pricing объяви exchange, входящую очередь и привязку, затем подключи обработчик события.
- Настрой retry и DLQ на стороне Pricing. Имена, задержка, лимит попыток и обработка окончательного отказа остаются частью реализации consumer Pricing. Как пример можно посмотреть [consumer Monitoring](../../../src/monitoring_service/entrypoints/consumer.py) и его [топологию результатов сбора](../../../src/monitoring_service/rabbitmq/topology/collections.py).

## Как проверить локально

1. В общем тестовом vhost запусти consumer Pricing и Monitoring с отключённым временным объявлением очереди Pricing и её привязки. Monitoring продолжает объявлять `prices.update.commands` для публикации.
2. Подтверди импорт предложения конкурента или обработай пачку с изменением конкурентных данных. Проверь, что Pricing получил `product.competitor_prices_updated` с ID товара и версией снимка. Сначала можно проверить доставку события, пока HTTP-контракт согласовывается.
3. После подключения retry и DLQ проверь возврат события при временной ошибке и попадание в DLQ после окончательного отказа.

После успешного прогона уберите временные вызовы `declare_prices_update_queue()` и `bind_prices_update_queue()` из [publisher Monitoring](../../../src/monitoring_service/entrypoints/publisher.py). Если новая очередь объявляется с дополнительными аргументами DLX, для локальной проверки используй чистый vhost.
