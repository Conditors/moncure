"""Assign daily slots to existing products with active competitors."""

from datetime import UTC, datetime, timedelta
from hashlib import sha256

import sqlalchemy as sa

from alembic import op

revision = "f42b9c15a807"
down_revision = "c6299270739b"
branch_labels = None
depends_on = None


def upgrade() -> None:
    connection = op.get_bind()
    products = connection.execute(sa.text("""
        SELECT p.organization_id, p.id
        FROM products AS p
        WHERE p.next_refresh_at IS NULL
          AND EXISTS (
            SELECT 1 FROM competitor_offers AS c
            WHERE c.organization_id = p.organization_id
              AND c.product_id = p.id AND c.is_active
          )
    """)).all()
    now = datetime.now(UTC)
    update = sa.text("""
        UPDATE products SET next_refresh_at = :next_refresh_at
        WHERE organization_id = :organization_id AND id = :product_id
          AND next_refresh_at IS NULL
    """)
    schedules = []
    for organization_id, product_id in products:
        digest = sha256(organization_id.bytes + product_id.bytes).digest()
        minute = int.from_bytes(digest, byteorder="big") % 1440
        slot = now.replace(hour=minute // 60, minute=minute % 60, second=0, microsecond=0)
        if slot <= now:
            slot += timedelta(days=1)
        schedules.append({
            "organization_id": organization_id,
            "product_id": product_id,
            "next_refresh_at": slot,
        })
    if schedules:
        connection.execute(update, schedules)


def downgrade() -> None:
    # Existing schedules are valid before the backfill as well.
    pass
