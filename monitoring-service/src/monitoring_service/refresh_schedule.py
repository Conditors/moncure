from hashlib import sha256
from datetime import UTC, datetime, timedelta
from uuid import UUID


def calculate_next_refresh_at(
    organization_id: UUID,
    product_id: UUID,
    now: datetime
) -> datetime:
    
    digest = sha256(organization_id.bytes + product_id.bytes).digest()
    number = int.from_bytes(digest, byteorder="big")
    minute_of_day = number % 1440

    hour, minute = divmod(minute_of_day, 60)

    now_utc = now.astimezone(UTC)

    slot = now_utc.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if slot <= now_utc:
        slot += timedelta(days=1)
    return slot
    