

from uuid import UUID


class ProbeClaimError(RuntimeError):
    def __init__(
        self,
        batch_id: UUID,
    ):
        self.batch_id = batch_id
    
        super().__init__(f"batch with id={batch_id} imposible can update breaker condition")