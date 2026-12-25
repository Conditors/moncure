from collections.abc import Callable
from datetime import datetime
from uuid import UUID

from monitoring_service.contracts.collection import CollectionCompletedV1, ImportDraftV1
from monitoring_service.db.models.import_job import ImportJobStatus
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.exceptions.domain_exceptions import ImportJobNotFoundError, ImportJobImpossibleUpdateError
from monitoring_service.services.import_dto import ImportJobDetails, ImportJobResult


class ImportJobService:
    def __init__(self, uow_factory: Callable[[], UnitOfWork]) -> None:
        self._uow_factory = uow_factory

    async def apply_collection_result(self, event: CollectionCompletedV1) -> bool:
        if event.job_kind != "IMPORT_JOB":
            raise ValueError("Expected IMPORT_JOB result")

        async with self._uow_factory() as work:
            is_new = await work.inbox.try_add(
                event_id=event.message_id, event_type="collection.completed"
            )

            if not is_new:
                return False

            existed_job = await work.import_jobs.get_by_id_for_update(event.job_id)
            if existed_job is None:
                raise ImportJobNotFoundError(event.job_id)

            if existed_job.status not in (ImportJobStatus.PENDING, ImportJobStatus.PROCESSING):
                await work.commit()
                return False

            if event.status == "FAILED":
                existed_job.error_code = event.error.code
                existed_job.error_message = event.error.message
                existed_job.status = ImportJobStatus.FAILED

            elif event.data.availability_status != "AVAILABLE":
                existed_job.error_code = "product_unavailable"
                existed_job.status = ImportJobStatus.FAILED

            elif event.data.currency != "RUB":
                existed_job.error_code = "unsupported_currency"
                existed_job.status = ImportJobStatus.FAILED

            else:
                draft_data = ImportDraftV1(
                    name=event.data.name,
                    price=event.data.price,
                    currency=event.data.currency,
                    article=event.data.article,
                    source=event.data.source,
                )
                existed_job.status = ImportJobStatus.READY_FOR_REVIEW
                existed_job.draft_data = draft_data.model_dump(mode="json")
                existed_job.result_observed_at = event.completed_at

            await work.commit()
            return True

    async def expire_stale_imports(self, *, older_than: datetime, limit: int) -> int:
        async with self._uow_factory() as work:
            jobs = await work.import_jobs.get_expired_for_update(
                older_than=older_than, limit=limit
            )
            for job in jobs:
                job.status = ImportJobStatus.FAILED
                job.error_code = "collection_timeout"
                job.error_message = "Collector did not return a result before the import expired."
            await work.commit()
            return len(jobs)

    async def get(self, job_id: UUID, organization_id: UUID) -> ImportJobDetails:
        async with self._uow_factory() as work:
            job = await work.import_jobs.get_by_id_for_organization(
                organization_id=organization_id, job_id=job_id
            )

            if job is None:
                raise ImportJobNotFoundError(job_id)

            match job.status:
                case ImportJobStatus.PENDING | ImportJobStatus.PROCESSING:
                    return ImportJobDetails(
                        job_id=job.id,
                        status=job.status,
                    )

                case ImportJobStatus.READY_FOR_REVIEW:
                    return ImportJobDetails(
                        job_id=job.id,
                        status=job.status,
                        draft_data=ImportDraftV1.model_validate(job.draft_data),
                    )

                case ImportJobStatus.COMPLETED:
                    return ImportJobDetails(
                        job_id=job.id,
                        status=job.status,
                        created_product_id=job.created_product_id,
                        created_competitor_offer_id=job.created_competitor_offer_id,
                    )

                case ImportJobStatus.FAILED:
                    return ImportJobDetails(
                        job_id=job.id,
                        status=job.status,
                        error_code=job.error_code,
                    )

                case ImportJobStatus.REJECTED:
                    return ImportJobDetails(
                        job_id=job.id,
                        status=job.status,
                        draft_data=ImportDraftV1.model_validate(job.draft_data),       
                    )

    async def reject(self, organization_id: UUID, job_id: UUID) -> ImportJobResult:
        async with self._uow_factory() as work:
            job = await work.import_jobs.get_by_id_for_update_for_organization(
                organization_id=organization_id,
                job_id=job_id,
            )

            if job is None:
                raise ImportJobNotFoundError(job_id)

            if job.status in (
                ImportJobStatus.PENDING, ImportJobStatus.PROCESSING,
                ImportJobStatus.COMPLETED, ImportJobStatus.FAILED,
            ):
                raise ImportJobImpossibleUpdateError(job_id)

            elif job.status == ImportJobStatus.REJECTED:
                return ImportJobResult(job_id=job.id, status=job.status)

            job.status = ImportJobStatus.REJECTED

            result = ImportJobResult(job.id, job.status)
            await work.commit()
            return result