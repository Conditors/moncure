# Обмен Monitoring с Pricing

Monitoring хранит товары и предложения конкурентов. Pricing получает данные нужного товара из Monitoring для расчёта рекомендации. Каталог хранится в Monitoring.

[Чек-лист подключения RabbitMQ в Pricing](setup/pricing.md).

## Что работает

Monitoring публикует событие `product.competitor_prices_updated` версии 1 через Outbox и RabbitMQ. Оно создаётся при подтверждении предложения конкурента и при финализации пачки, которая изменила цену или доступность хотя бы одного предложения. Финализация создаёт одно событие на новую версию конкурентного снимка товара. [ADR 0002](../adr/0002-atomic-competitor-snapshot.md)

Событие содержит `organization_id`, `product_id`, `prices_version` и служебные поля `message_id`, `contract_version`, `occurred_at`. Этих идентификаторов достаточно, чтобы определить товар для расчёта. [Модель сообщения](../../src/monitoring_service/contracts/competitor_prices.py) · [Маршрутизация RabbitMQ](../../src/monitoring_service/rabbitmq/topology/competitor_prices_updated.py)

## Черновик HTTP-контракта

HTTP-вызов идёт от Pricing к Monitoring. Pricing запрашивает конкурентный снимок нужного товара по `organization_id` и `product_id`, затем использует полученные цены и доступность для расчёта рекомендации. HTTP-интерфейс выдачи снимка в Monitoring и обработчик события в Pricing предстоит подключить.

Первая версия HTTP-контракта есть в черновике. Её уточнят вместе с разработчиком Pricing, когда он приступит к расчёту по данным Monitoring. На согласовании остаются путь и метод запроса, формат ответа с версией снимка и поведение при недоступности Monitoring. Для фонового расчёта также нужно определить, какую версию использовать, если к моменту HTTP-запроса Monitoring уже опубликовал более свежий снимок.
