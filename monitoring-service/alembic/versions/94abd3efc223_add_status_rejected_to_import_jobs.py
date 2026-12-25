"""add status rejected to import_jobs

Revision ID: 94abd3efc223
Revises: f42b9c15a807
Create Date: 2026-12-25 19:31:26.334459

"""
import sqlalchemy as sa

from alembic import op

revision = "94abd3efc223"
down_revision = "f42b9c15a807"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TYPE import_job_status ADD VALUE 'rejected'")


def downgrade() -> None:
    # Prevent a concurrent rejection between the data check and the type change.
    op.execute("LOCK TABLE import_jobs IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM import_jobs WHERE status = 'rejected') THEN
                RAISE EXCEPTION 'Cannot downgrade import_job_status while rejected imports exist';
            END IF;
        END $$;
    """)

    # PostgreSQL cannot remove an enum label in place. Rebuild only the
    # predicates that refer to constants of the old type.
    op.drop_index("idx_import_jobs_awaiting_result_created", table_name="import_jobs")
    op.drop_index("uq_import_jobs_active_own_url", table_name="import_jobs")
    op.drop_index("uq_import_jobs_active_competitor_url", table_name="import_jobs")
    op.drop_constraint("ck_import_jobs_created_product", "import_jobs", type_="check")
    op.drop_constraint("ck_import_jobs_created_competitor_offer", "import_jobs", type_="check")
    op.alter_column("import_jobs", "status", server_default=None)
    op.execute("ALTER TYPE import_job_status RENAME TO import_job_status_old")
    op.execute("""
        CREATE TYPE import_job_status AS ENUM (
            'pending', 'processing', 'ready_for_review', 'completed', 'failed'
        )
    """)
    op.execute("""
        ALTER TABLE import_jobs ALTER COLUMN status TYPE import_job_status
        USING status::text::import_job_status
    """)
    op.execute("DROP TYPE import_job_status_old")
    op.alter_column("import_jobs", "status", server_default="pending")
    op.create_check_constraint(
        "ck_import_jobs_created_product",
        "import_jobs",
        """
        (job_type = 'own_product_import' AND (
            (status = 'completed' AND created_product_id IS NOT NULL)
            OR (status <> 'completed' AND created_product_id IS NULL)
        ))
        OR (job_type = 'competitor_offer_import' AND created_product_id IS NULL)
        """,
    )
    op.create_check_constraint(
        "ck_import_jobs_created_competitor_offer",
        "import_jobs",
        "(job_type = 'competitor_offer_import' AND status = 'completed') "
        "= (created_competitor_offer_id IS NOT NULL)",
    )
    op.create_index(
        "idx_import_jobs_awaiting_result_created",
        "import_jobs",
        ["created_at", "id"],
        postgresql_where=sa.text("status IN ('pending', 'processing')"),
    )
    active = "status IN ('pending', 'processing', 'ready_for_review')"
    op.create_index(
        "uq_import_jobs_active_own_url",
        "import_jobs",
        ["organization_id", "normalized_url"],
        unique=True,
        postgresql_where=sa.text(f"job_type = 'own_product_import' AND {active}"),
    )
    op.create_index(
        "uq_import_jobs_active_competitor_url",
        "import_jobs",
        ["organization_id", "target_product_id", "normalized_url"],
        unique=True,
        postgresql_where=sa.text(f"job_type = 'competitor_offer_import' AND {active}"),
    )
