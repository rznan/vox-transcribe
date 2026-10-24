from typing import Protocol
from uuid import UUID

from src.domain.entities import Batch, Task, TaskAttempt, Worker


class WorkerClient(Protocol):
    async def request_processing(
        self,
        worker: Worker,
        task_id: int,
        task_size: int,
        language: str,
        master_id: UUID,
    ) -> bool: ...

    async def execute_task(
        self,
        worker: Worker,
        task: Task,
        attempt: TaskAttempt,
    ) -> TaskAttempt: ...
