from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

from src.application.repository_factory import RepositoryFactory
from src.application.scheduler.task_scheduler import TaskPersistenceEvent, TaskScheduler
from src.domain.entities import Batch, Task
from src.domain.interfaces.services import TaskService
from src.domain.value_objects.enums import TaskAttemptStatus, TaskStatus

logger = logging.getLogger(__name__)


class TaskServiceImpl(TaskService):
    """Coordinates persistence while the scheduler owns live task state."""

    TERMINAL_STATUSES = {
        TaskStatus.CANCELLED,
        TaskStatus.SUCCEEDED,
        TaskStatus.FAILED,
    }

    def __init__(
        self,
        repository_factory: RepositoryFactory,
        scheduler: TaskScheduler,
        *,
        persistence_retries: int = 3,
    ) -> None:
        if persistence_retries < 1:
            raise ValueError("persistence_retries precisa ser pelo menos 1.")
        self.repository_factory = repository_factory
        self.scheduler = scheduler
        self.persistence_retries = persistence_retries
        self._persistence_queue = scheduler.persistence_queue
        self._persistence_task: asyncio.Task[None] | None = None
        self._lifecycle_lock = asyncio.Lock()

    async def start(self) -> None:
        """Start persistence consumption, restore state, then schedule work."""
        async with self._lifecycle_lock:
            if self._persistence_task is not None and not self._persistence_task.done():
                return
            self._persistence_task = asyncio.create_task(
                self._consume_persistence_events(),
                name="task-persistence-consumer",
            )

        try:
            await self.restore_pending_batches()
            await self.scheduler.start()
        except Exception:
            await self.stop(graceful=False)
            raise

    async def stop(self, *, graceful: bool = True) -> None:
        """Stop scheduling, drain persistence events, and stop the consumer."""
        await self.scheduler.stop(graceful=graceful)
        consumer = self._persistence_task
        if consumer is None:
            return
        await self._persistence_queue.join()
        await self._persistence_queue.put(None)
        await consumer
        self._persistence_task = None

    async def restore_pending_batches(self) -> None:
        """Restore batch/task snapshots and requeue work interrupted by a restart."""
        offset = 0
        page_size = 100
        while True:
            async with self.repository_factory() as repositories:
                summaries = await repositories.batches.list_all(
                    limit=page_size,
                    offset=offset,
                )
                batches = []
                for summary in summaries:
                    batch = await repositories.batches.get_with_tasks(summary.id)
                    if batch is not None:
                        batches.append(batch)

            if not summaries:
                return

            for batch in batches:
                changed_tasks = []
                for task in batch.tasks:
                    if task.status in {
                        TaskStatus.ASSIGNED,
                        TaskStatus.RUNNING,
                        TaskStatus.CANCEL_REQUESTED,
                    }:
                        task.status = TaskStatus.REQUEUED
                        attempt = task.current_attempt
                        if attempt is not None and attempt.status in {
                            TaskAttemptStatus.PENDING,
                            TaskAttemptStatus.RUNNING,
                        }:
                            attempt.status = TaskAttemptStatus.TIMED_OUT
                            attempt.finished_at = datetime.now(timezone.utc)
                            attempt.logs = "Core reiniciado durante a execução."
                        if len(task.attempts) >= self.scheduler.max_attempts:
                            task.status = TaskStatus.FAILED
                        changed_tasks.append(task)

                await self.scheduler.register_batch(batch)
                for task in changed_tasks:
                    await self.scheduler.notify_task_changed(task)

            if len(summaries) < page_size:
                return
            offset += len(summaries)

    async def create_batch(self, new_batch: Batch) -> Batch:
        self._validate_new_batch(new_batch)
        for task in new_batch.tasks:
            task.status = TaskStatus.SUBMITTED

        async with self.repository_factory() as repositories:
            created_batch = await repositories.batches.add(new_batch)
            batch = await repositories.batches.get_with_tasks(created_batch.id)
        if batch is None:
            batch = created_batch

        await self.scheduler.register_batch(batch)
        return batch

    async def delete_batch(self, batch_id: int) -> None:
        batch = await self.get_batch(batch_id)
        if batch is None:
            raise LookupError(f"Batch {batch_id} não encontrado.")

        await self.scheduler.cancel_batch(batch_id)
        async with self.repository_factory() as repositories:
            deleted = await repositories.batches.delete(batch_id)
            if not deleted:
                raise LookupError(f"Batch {batch_id} não encontrado.")
        await self.scheduler.remove_batch(batch_id)

    async def get_task(self, task_id: int) -> Task | None:
        task = await self.scheduler.get_task(task_id)
        if task is not None:
            return task
        async with self.repository_factory() as repositories:
            task = await repositories.tasks.get_by_id(task_id)
        if task is not None:
            await self.scheduler.register_task(task)
        return task

    async def get_batch(self, batch_id: int) -> Batch | None:
        batch = await self.scheduler.get_batch(batch_id)
        if batch is not None:
            return batch
        async with self.repository_factory() as repositories:
            batch = await repositories.batches.get_with_tasks(batch_id)
        if batch is not None:
            await self.scheduler.register_batch(batch)
        return batch

    async def list_batches(self, limit: int = 100, offset: int = 0) -> list[Batch]:
        return await self.scheduler.list_batches(limit=limit, offset=offset)

    async def cancel_batch(self, batch_id: int) -> Batch:
        batch = await self.scheduler.cancel_batch(batch_id)
        if batch is None:
            raise LookupError(f"Batch {batch_id} não encontrado.")
        return batch

    def _validate_new_batch(self, batch: Batch) -> None:
        if not batch.tasks:
            raise ValueError("O batch precisa conter ao menos uma tarefa.")
        for task in batch.tasks:
            if task.status in self.TERMINAL_STATUSES:
                raise ValueError(
                    "Não é possível submeter uma tarefa em estado terminal."
                )

    async def _consume_persistence_events(self) -> None:
        while True:
            event = await self._persistence_queue.get()
            if event is None:
                self._persistence_queue.task_done()
                return

            try:
                await self._persist_event_with_retries(event)
            except Exception as exc:
                if (
                    event.acknowledgement is not None
                    and not event.acknowledgement.done()
                ):
                    event.acknowledgement.set_exception(exc)
                logger.exception(
                    "Não foi possível persistir a task %s após %s tentativas.",
                    event.task._id,
                    self.persistence_retries,
                )
            else:
                if (
                    event.acknowledgement is not None
                    and not event.acknowledgement.done()
                ):
                    event.acknowledgement.set_result(None)
            finally:
                self._persistence_queue.task_done()

    async def _persist_event_with_retries(
        self,
        event: TaskPersistenceEvent,
    ) -> None:
        last_error: Exception | None = None
        for attempt_number in range(self.persistence_retries):
            try:
                async with self.repository_factory() as repositories:
                    await repositories.tasks.update(event.task)
                return
            except Exception as exc:
                last_error = exc
                if attempt_number + 1 < self.persistence_retries:
                    await asyncio.sleep(0.05 * (2**attempt_number))
        assert last_error is not None
        raise last_error
