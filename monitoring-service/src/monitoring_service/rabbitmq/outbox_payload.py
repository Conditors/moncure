from pydantic import ValidationError

from monitoring_service.contracts.collection import (
    CollectionRequestedPayloadV1,
    CollectionRequestedV1,
)
from monitoring_service.contracts.competitor_prices import (
    CompetitorPricesUpdatedPayloadV1,
    CompetitorPricesUpdatedV1,
)
from monitoring_service.db.models.rabbitmq_outbox import RabbitMqOutbox


class OutboxSerializationError(ValueError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def serialize_outbox_event(event: RabbitMqOutbox) -> bytes:
    envelope: CollectionRequestedV1 | CompetitorPricesUpdatedV1
    try:
        match event.event_type:
            case "collection.requested":
                collection_payload = CollectionRequestedPayloadV1.model_validate(
                    event.payload
                )
                envelope = CollectionRequestedV1(
                    message_id=event.event_id,
                    contract_version=event.schema_version,
                    job_id=collection_payload.job_id,
                    job_kind=collection_payload.job_kind,
                    url=collection_payload.url,
                    requested_at=event.occurred_at,
                )
            case "product.competitor_prices_updated":
                pricing_payload = CompetitorPricesUpdatedPayloadV1.model_validate(
                    event.payload
                )
                envelope = CompetitorPricesUpdatedV1(
                    message_id=event.event_id,
                    contract_version=event.schema_version,
                    organization_id=pricing_payload.organization_id,
                    product_id=pricing_payload.product_id,
                    prices_version=pricing_payload.prices_version,
                    occurred_at=event.occurred_at,
                )
            case _:
                raise OutboxSerializationError("unsupported_event_type")
    except ValidationError as error:
        raise OutboxSerializationError("invalid_payload") from error

    return envelope.model_dump_json().encode("utf-8")
