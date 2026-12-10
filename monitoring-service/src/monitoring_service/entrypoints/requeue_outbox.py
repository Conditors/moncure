import argparse
import asyncio
import json
from pathlib import Path
from uuid import UUID

from monitoring_service.db.session import async_engine, async_session_factory
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.rabbitmq.outbox_payload import OutboxSerializationError
from monitoring_service.services.outbox_recovery import (
    OutboxRecoveryError,
    requeue_failed_event,
)


async def _requeue(event_id: UUID, payload: dict[str, object] | None) -> None:
    try:
        await requeue_failed_event(
            lambda: UnitOfWork(async_session_factory),
            event_id,
            replacement_payload=payload,
        )
    finally:
        await async_engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Return a failed Outbox event to publishing."
    )
    parser.add_argument("event_id", type=UUID)
    parser.add_argument(
        "--payload-file", type=Path, help="JSON object with the corrected payload"
    )
    args = parser.parse_args()

    payload = None
    if args.payload_file is not None:
        try:
            payload = json.loads(args.payload_file.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            parser.exit(1, f"Unable to read payload file: {error}\n")
        if not isinstance(payload, dict):
            parser.exit(1, "Payload file must contain a JSON object.\n")

    try:
        asyncio.run(_requeue(args.event_id, payload))
    except (OutboxRecoveryError, OutboxSerializationError) as error:
        parser.exit(1, f"Event {args.event_id} was not requeued: {error}\n")
    print(f"Event {args.event_id} queued for publishing.")


if __name__ == "__main__":
    main()
