from __future__ import annotations

import asyncio
import copy
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable
from uuid import UUID

from src.application.scheduler.data_strutures import (
    BatchCircularList,
    BatchNotFoundError,
    QueueMismatchError,
)
from src.application.scheduler.load_balancer import LoadBalancer
from src.domain.entities import Batch, Task, TaskAttempt, Worker
from src.domain.interfaces.transport import WorkerClient
from src.domain.value_objects.enums import TaskAttemptStatus, TaskStatus

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class TaskPersistenceEvent:
    """Immutable-in-practice task snapshot sent to the persistence consumer."""

    task: Task
    acknowledgement: asyncio.Future[None] | None = None


class TaskScheduler:
    """Owns live task state and dispatches tasks to available workers."""

    TERMINAL_STATUSES = {
        TaskStatus.SUCCEEDED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
    }

    def __init__(
        self,
        load_balancer: LoadBalancer,
        worker_client: WorkerClient,
        master_id: UUID,
        *,
        max_attempts: int = 3,
        max_concurrent_tasks: int = 32,
        shutdown_timeout: float = 30,
        attempt_id_factory: Callable[[], int] | None = None,
        task_queue: BatchCircularList | None = None,
        persistence_queue: asyncio.Queue[TaskPersistenceEvent | None] | None = None,
    ) -> None:
        self._validate_configuration(
            max_attempts=max_attempts,
            max_concurrent_tasks=max_concurrent_tasks,
            shutdown_timeout=shutdown_timeout,
        )

        self.load_balancer = load_balancer
        self.worker_client = worker_client
        self.master_id = master_id
        self.max_attempts = max_attempts
        self.shutdown_timeout = shutdown_timeout
        self.attempt_id_factory = attempt_id_factory
        self._next_attempt_id = 1

        self.task_circular_list = (
            task_queue if task_queue is not None else BatchCircularList()
        )
        self.persistence_queue = (
            persistence_queue if persistence_queue is not None else asyncio.Queue()
        )
        self.batches: dict[int, Batch] = {}
        self.tasks: dict[int, Task] = {}

        self._dispatch_slots = asyncio.Semaphore(max_concurrent_tasks)
        self._lifecycle_lock = asyncio.Lock()
        self._schedule_task: asyncio.Task[None] | None = None
        self._in_flight: dict[int, asyncio.Task[None]] = {}

    @staticmethod
    def _validate_configuration(
        *,
        max_attempts: int,
        max_concurrent_tasks: int,
        shutdown_timeout: float,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts precisa ser pelo menos 1.")
        if max_concurrent_tasks < 1:
            raise ValueError("max_concurrent_tasks precisa ser pelo menos 1.")
        if shutdown_timeout <= 0:
            raise ValueError("shutdown_timeout precisa ser positivo.")

    async def start(self) -> None:
        """Start the scheduling loop once."""
        async with self._lifecycle_lock:
            if self._schedule_task is not None and not self._schedule_task.done():
                return
            self._schedule_task = asyncio.create_task(
                self._schedule_loop(),
                name="task-scheduler",
            )

    async def stop(self, *, graceful: bool = True) -> None:
        """Stop taking new tasks, then drain or cancel in-flight dispatches."""
        await self._stop_schedule_loop()
        await self._stop_in_flight_dispatches(graceful=graceful)

    async def _stop_schedule_loop(self) -> None:
        async with self._lifecycle_lock:
            schedule_task = self._schedule_task
            self._schedule_task = None
            if schedule_task is not None:
                schedule_task.cancel()
                await asyncio.gather(schedule_task, return_exceptions=True)

    async def _stop_in_flight_dispatches(self, *, graceful: bool) -> None:
        in_flight = list(self._in_flight.values())
        if not in_flight:
            return

        if graceful:
            _, pending = await asyncio.wait(
                in_flight,
                timeout=self.shutdown_timeout,
            )
            in_flight = list(pending)

        for dispatch in in_flight:
            dispatch.cancel()
        if in_flight:
            await asyncio.gather(*in_flight, return_exceptions=True)

    async def register_batch(self, batch: Batch) -> None:
        """Add a persisted batch to memory and enqueue its dispatchable tasks."""
        batch_id = batch.id
        if self._should_ignore_batch(batch):
            return

        self.batches[batch_id] = batch
        dispatchable, changed_tasks = self._prepare_batch_tasks(batch)
        self._enqueue_batch(batch, dispatchable)
        await self._publish_tasks(changed_tasks)

    def _should_ignore_batch(self, batch: Batch) -> bool:
        existing = self.batches.get(batch.id)
        # Live in-memory state wins over a stale reload from persistence.
        return existing is not None and existing is not batch

    def _prepare_batch_tasks(self, batch: Batch) -> tuple[list[Task], list[Task]]:
        dispatchable: list[Task] = []
        changed_tasks: list[Task] = []

        for task in batch.tasks:
            self._validate_batch_task(task, batch.id)
            self.tasks[task.id] = task
            self._synchronize_attempt_id_sequence(task)

            if task.status in self.TERMINAL_STATUSES:
                continue
            if task.status is TaskStatus.SUBMITTED:
                task.status = TaskStatus.QUEUED
                changed_tasks.append(task)
            dispatchable.append(task)

        return dispatchable, changed_tasks

    @staticmethod
    def _validate_batch_task(task: Task, batch_id: int) -> None:
        if task._id is None:
            raise ValueError("Todas as tasks precisam estar persistidas.")
        if task.batch_id != batch_id:
            raise ValueError("A task não pertence ao batch recebido.")

    def _synchronize_attempt_id_sequence(self, task: Task) -> None:
        persisted_attempt_ids = [
            attempt._id for attempt in task.attempts if attempt._id is not None
        ]
        if persisted_attempt_ids:
            self._next_attempt_id = max(
                self._next_attempt_id,
                max(persisted_attempt_ids) + 1,
            )

    def _enqueue_batch(self, batch: Batch, tasks: list[Task]) -> None:
        if not tasks:
            return
        self.task_circular_list.append(
            Batch(
                _id=batch.id,
                created_at=batch.created_at,
                tasks=tasks,
            )
        )

    async def remove_batch(self, batch_id: int) -> Batch | None:
        """Cancel unfinished work and remove the batch from the live registry."""
        batch = await self.cancel_batch(batch_id)
        if batch is None:
            return None

        self.batches.pop(batch_id, None)
        self._remove_batch_tasks_from_registry(batch)
        return batch

    def _remove_batch_tasks_from_registry(self, batch: Batch) -> None:
        for task in batch.tasks:
            if task._id is not None:
                self.tasks.pop(task.id, None)

    async def cancel_batch(self, batch_id: int) -> Batch | None:
        """Cancel queued and in-flight tasks, waiting for task snapshots to persist."""
        batch = self.batches.get(batch_id)
        if batch is None:
            return None

        self._remove_batch_from_queue(batch_id)
        changed_tasks, active_jobs = self._cancel_unfinished_batch_tasks(batch)
        if active_jobs:
            await asyncio.gather(*active_jobs, return_exceptions=True)
        await self._publish_tasks(changed_tasks, wait_for_persistence=True)
        return batch

    def _remove_batch_from_queue(self, batch_id: int) -> None:
        try:
            self.task_circular_list.remove(batch_id)
        except BatchNotFoundError:
            pass

    def _cancel_unfinished_batch_tasks(
        self,
        batch: Batch,
    ) -> tuple[list[Task], list[asyncio.Task[None]]]:
        changed_tasks: list[Task] = []
        active_jobs: list[asyncio.Task[None]] = []

        for task in batch.tasks:
            if task.status in self.TERMINAL_STATUSES:
                continue

            self._mark_task_cancelled(task)
            changed_tasks.append(task)
            job = self._cancel_in_flight_job(task.id)
            if job is not None:
                active_jobs.append(job)

        return changed_tasks, active_jobs

    @staticmethod
    def _mark_task_cancelled(task: Task) -> None:
        task.status = TaskStatus.CANCELLED
        attempt = task.current_attempt
        if attempt is None or attempt.status in {
            TaskAttemptStatus.SUCCESS,
            TaskAttemptStatus.FAILED,
            TaskAttemptStatus.TIMED_OUT,
            TaskAttemptStatus.CANCELLED,
        }:
            return

        attempt.status = TaskAttemptStatus.CANCELLED
        attempt.finished_at = datetime.now(timezone.utc)

    def _cancel_in_flight_job(self, task_id: int) -> asyncio.Task[None] | None:
        job = self._in_flight.get(task_id)
        if job is None or job.done():
            return None
        job.cancel()
        return job

    async def get_task(self, task_id: int) -> Task | None:
        return self.tasks.get(task_id)

    async def register_task(self, task: Task) -> None:
        """Cache a task snapshot loaded by the application service."""
        if task._id is None:
            raise ValueError(
                "A task precisa estar persistida para entrar no scheduler."
            )
        self.tasks[task.id] = task

    async def notify_task_changed(
        self,
        task: Task,
        *,
        wait_for_persistence: bool = False,
    ) -> None:
        await self._publish_task(task, wait_for_persistence=wait_for_persistence)

    async def get_batch(self, batch_id: int) -> Batch | None:
        return self.batches.get(batch_id)

    async def list_batches(self, limit: int = 100, offset: int = 0) -> list[Batch]:
        if limit < 0 or offset < 0:
            raise ValueError("limit e offset não podem ser negativos.")
        values = list(self.batches.values())
        return values[offset : offset + limit]

    async def _schedule_loop(self) -> None:
        while True:
            task = await self._get_next_task_with_dispatch_slot()
            if task.status in self.TERMINAL_STATUSES:
                self._dispatch_slots.release()
                continue
            self._start_task_dispatch(task)

    async def _get_next_task_with_dispatch_slot(self) -> Task:
        await self._dispatch_slots.acquire()
        try:
            return await self.task_circular_list.get_next_task()
        except BaseException:
            # Do not leak a concurrency slot when waiting for the queue is cancelled.
            self._dispatch_slots.release()
            raise

    def _start_task_dispatch(self, task: Task) -> None:
        job = asyncio.create_task(
            self._process_task(task),
            name=f"dispatch-task-{task.id}",
        )
        self._in_flight[task.id] = job
        job.add_done_callback(self._dispatch_finished(task.id))

    def _dispatch_finished(
        self,
        task_id: int,
    ) -> Callable[[asyncio.Task[None]], None]:
        def finish(completed: asyncio.Task[None]) -> None:
            self._in_flight.pop(task_id, None)
            self._dispatch_slots.release()
            self._log_dispatch_failure(task_id, completed)

        return finish

    @staticmethod
    def _log_dispatch_failure(
        task_id: int,
        completed: asyncio.Task[None],
    ) -> None:
        if completed.cancelled():
            return

        error = completed.exception()
        if error is None:
            return

        logger.error(
            "Falha não tratada ao despachar task %s.",
            task_id,
            exc_info=(type(error), error, error.__traceback__),
        )

    async def _process_task(self, task: Task) -> None:
        worker: Worker | None = None
        attempt: TaskAttempt | None = None

        try:
            if task.status in self.TERMINAL_STATUSES:
                return

            worker = await self.load_balancer.acquire_worker(task.language)
            if task.status in self.TERMINAL_STATUSES:
                return

            attempt = self._create_task_attempt(task, worker)
            await self._publish_task(task, wait_for_persistence=True)

            accepted = await self._request_worker_processing(task, worker)
            if not accepted:
                await self._handle_rejected_attempt(task, attempt)
                return

            await self._mark_attempt_running(task, attempt)
            attempt = await self.worker_client.execute_task(worker, task, attempt)
            await self._complete_attempt(task, attempt)

        except asyncio.CancelledError:
            await self._handle_dispatch_cancellation(task, attempt)
        except Exception as exc:
            await self._handle_dispatch_error(task, attempt, exc)
        finally:
            if worker is not None:
                await self.load_balancer.release_worker(worker.id)

    def _create_task_attempt(self, task: Task, worker: Worker) -> TaskAttempt:
        task.status = TaskStatus.ASSIGNED
        return task.create_attempt(worker.id, self._allocate_attempt_id())

    async def _request_worker_processing(self, task: Task, worker: Worker) -> bool:
        return await self.worker_client.request_processing(
            worker=worker,
            task_id=task.id,
            task_size=task.size,
            language=task.language,
            master_id=self.master_id,
        )

    async def _handle_rejected_attempt(
        self,
        task: Task,
        attempt: TaskAttempt,
    ) -> None:
        self._mark_attempt_failed(
            attempt,
            "Worker rejeitou a solicitação de processamento.",
        )
        self._apply_attempt_result(task, attempt)
        await self._publish_task(task, wait_for_persistence=True)

    async def _mark_attempt_running(
        self,
        task: Task,
        attempt: TaskAttempt,
    ) -> None:
        task.status = TaskStatus.RUNNING
        attempt.status = TaskAttemptStatus.RUNNING
        await self._publish_task(task, wait_for_persistence=True)

    async def _complete_attempt(self, task: Task, attempt: TaskAttempt) -> None:
        if attempt.finished_at is None:
            attempt.finished_at = datetime.now(timezone.utc)
        self._apply_attempt_result(task, attempt)
        await self._publish_task(task, wait_for_persistence=True)

    async def _handle_dispatch_cancellation(
        self,
        task: Task,
        attempt: TaskAttempt | None,
    ) -> None:
        if task.status in self.TERMINAL_STATUSES:
            return

        task.status = TaskStatus.REQUEUED
        if attempt is not None:
            self._mark_attempt_cancelled(
                attempt,
                "Despacho interrompido durante o encerramento do scheduler.",
            )
        self._enqueue_task(task)

        try:
            await asyncio.shield(self._publish_task(task))
        except Exception:
            pass

    async def _handle_dispatch_error(
        self,
        task: Task,
        attempt: TaskAttempt | None,
        error: Exception,
    ) -> None:
        if attempt is not None:
            self._mark_attempt_failed(attempt, f"Falha ao despachar task: {error}")
        self._apply_attempt_result(task, attempt)
        await self._publish_task(task, wait_for_persistence=True)

    @staticmethod
    def _mark_attempt_failed(attempt: TaskAttempt, logs: str) -> None:
        attempt.status = TaskAttemptStatus.FAILED
        attempt.finished_at = datetime.now(timezone.utc)
        attempt.logs = logs

    @staticmethod
    def _mark_attempt_cancelled(attempt: TaskAttempt, logs: str) -> None:
        attempt.status = TaskAttemptStatus.CANCELLED
        attempt.finished_at = datetime.now(timezone.utc)
        attempt.logs = logs

    def _apply_attempt_result(self, task: Task, attempt: TaskAttempt | None) -> None:
        if task.status is TaskStatus.CANCELLED:
            return
        if attempt is not None and attempt.status is TaskAttemptStatus.SUCCESS:
            task.status = TaskStatus.SUCCEEDED
        elif attempt is not None and attempt.status is TaskAttemptStatus.CANCELLED:
            task.status = TaskStatus.CANCELLED
        elif self._has_attempts_remaining(task):
            task.status = TaskStatus.REQUEUED
            self._enqueue_task(task)
        else:
            task.status = TaskStatus.FAILED

    def _has_attempts_remaining(self, task: Task) -> bool:
        return len(task.attempts) < self.max_attempts

    async def _publish_tasks(
        self,
        tasks: list[Task],
        *,
        wait_for_persistence: bool = False,
    ) -> None:
        for task in tasks:
            await self._publish_task(
                task,
                wait_for_persistence=wait_for_persistence,
            )

    async def _publish_task(
        self,
        task: Task,
        *,
        wait_for_persistence: bool = False,
    ) -> None:
        acknowledgement = (
            asyncio.get_running_loop().create_future() if wait_for_persistence else None
        )
        event = TaskPersistenceEvent(
            task=copy.deepcopy(task),
            acknowledgement=acknowledgement,
        )
        await self.persistence_queue.put(event)
        if acknowledgement is not None:
            await acknowledgement

    def _enqueue_task(self, task: Task) -> None:
        batch = self.batches.get(task.batch_id)
        if batch is None:
            return
        if self._try_enqueue_in_existing_batch(task):
            return
        self._append_task_to_queue(batch, task)

    def _try_enqueue_in_existing_batch(self, task: Task) -> bool:
        task_list = self.task_circular_list.items.get(task.batch_id)
        if task_list is None:
            return False

        try:
            task_list.enqueue(task.id)
            return True
        except (KeyError, ValueError, QueueMismatchError):
            return False

    def _append_task_to_queue(self, batch: Batch, task: Task) -> None:
        self.task_circular_list.append(
            Batch(
                _id=batch.id,
                created_at=batch.created_at,
                tasks=[task],
            )
        )

    def _allocate_attempt_id(self) -> int:
        if self.attempt_id_factory is not None:
            return self.attempt_id_factory()
        attempt_id = self._next_attempt_id
        self._next_attempt_id += 1
        return attempt_id
