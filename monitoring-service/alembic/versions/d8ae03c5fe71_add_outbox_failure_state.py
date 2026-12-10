"""Add recoverable failure state to RabbitMQ Outbox."""

import sqlalchemy as sa

from alembic import op

revision = "d8ae03c5fe71"
down_revision = "2b44d5e8def3"

TABLE = "rabbitmq_outbox_events"
INDEX = "idx_rabbitmq_outbox_unpublished"
CONSTRAINT = "ck_rabbitmq_outbox_failure_state"


def upgrade() -> None:
    op.add_column(TABLE, sa.Column("failed_at", sa.DateTime(timezone=True)))
    op.add_column(TABLE, sa.Column("failure_code", sa.String(50)))
    op.create_check_constraint(
        CONSTRAINT,
        TABLE,
        "(failed_at IS NULL) = (failure_code IS NULL) "
        "AND (failed_at IS NULL OR published_at IS NULL)",
    )
    op.drop_index(INDEX, table_name=TABLE)
    op.create_index(
        INDEX,
        TABLE,
        ["occurred_at", "event_id"],
        postgresql_where=sa.text("published_at IS NULL AND failed_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index(INDEX, table_name=TABLE)
    op.create_index(
        INDEX,
        TABLE,
        ["occurred_at", "event_id"],
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.drop_constraint(CONSTRAINT, TABLE, type_="check")
    op.drop_column(TABLE, "failure_code")
    op.drop_column(TABLE, "failed_at")
