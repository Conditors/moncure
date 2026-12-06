"""Index import jobs awaiting a Collector result."""

import sqlalchemy as sa

from alembic import op

revision: str = "4e80760877d9"
down_revision: str = "e87e90ab1b5c"
branch_labels: None = None
depends_on: None = None


def upgrade() -> None:
    op.create_index(
        "idx_import_jobs_awaiting_result_created",
        "import_jobs",
        ["created_at", "id"],
        postgresql_where=sa.text("status IN ('pending', 'processing')"),
    )


def downgrade() -> None:
    op.drop_index("idx_import_jobs_awaiting_result_created", table_name="import_jobs")
