import asyncio
from datetime import datetime
from uuid import uuid4

import pytest

from src.application.scheduler.load_balancer import RoundRobinLoadBalancer
from src.application.scheduler.task_scheduler import TaskScheduler
from src.domain.entities import Batch, Task, Worker
from src.domain.value_objects.enums import (
    TaskAttemptStatus,
    TaskStatus,
    WorkerRuntime,
)


def make_batch(task_count: int = 1) -> Batch:
    batch_id = 17
    return Batch(
        _id=batch_id,
        created_at=datetime(2026, 1, 1),
        tasks=[
            Task(
                _id=100 + index,
                _batch_id=batch_id,
                status=TaskStatus.SUBMITTED,
                artifact={},
                filename=f"audio-{index}.wav",
                size=100,
                language="pt-br",
            )
            for index in range(task_count)
        ],
    )


def make_worker() -> Worker:
    return Worker(
        id=uuid4(),
        name="worker",
        ip="127.0.0.1",
        port=5000,
        runtime=WorkerRuntime.CPU,
        simultaneous_capacity=2,
        languages_supported=["pt-br"],
    )


class FakeWorkerClient:
    def __init__(self, *, accepted: bool = True, block_execution: bool = False) -> None:
        self.accepted = accepted
        self.block_execution = block_execution
        self.request_count = 0
        self.execute_started = asyncio.Event()
        self.allow_execution = asyncio.Event()

    async def request_processing(self, **kwargs) -> bool:
        self.request_count += 1
        return self.accepted

    async def execute_task(self, worker, task, attempt):
        self.execute_started.set()
        if self.block_execution:
            await self.allow_execution.wait()
        attempt.status = TaskAttemptStatus.SUCCESS
        task.result_text = "recognized"
        return attempt


async def acknowledge_events(queue: asyncio.Queue) -> None:
    while True:
        event = await queue.get()
        try:
            if event is None:
                return
            if event.acknowledgement is not None and not event.acknowledgement.done():
                event.acknowledgement.set_result(None)
        finally:
            queue.task_done()


async def wait_for_status(task: Task, status: TaskStatus) -> None:
    async def poll() -> None:
        while task.status is not status:
            await asyncio.sleep(0.001)

    await asyncio.wait_for(poll(), timeout=1)


@pytest.mark.asyncio
async def test_dispatch_executes_task_and_publishes_persistable_snapshots() -> None:
    worker = make_worker()
    load_balancer = RoundRobinLoadBalancer()
    await load_balancer.register(worker)
    client = FakeWorkerClient()
    scheduler = TaskScheduler(
        load_balancer,
        client,
        uuid4(),
        attempt_id_factory=lambda: 555,
    )
    batch = make_batch()
    consumer = asyncio.create_task(acknowledge_events(scheduler.persistence_queue))

    await scheduler.register_batch(batch)
    await scheduler.start()
    try:
        await wait_for_status(batch.tasks[0], TaskStatus.SUCCEEDED)
        assert await scheduler.get_task(batch.tasks[0].id) is batch.tasks[0]
        assert client.request_count == 1
        assert batch.tasks[0].attempts[0].id == 555
        assert batch.tasks[0].attempts[0].status is TaskAttemptStatus.SUCCESS
        assert batch.tasks[0].result_text == "recognized"
        await scheduler.persistence_queue.join()
    finally:
        await scheduler.stop()
        await scheduler.persistence_queue.put(None)
        await consumer


@pytest.mark.asyncio
async def test_rejected_task_is_requeued_until_max_attempts_then_failed() -> None:
    worker = make_worker()
    load_balancer = RoundRobinLoadBalancer()
    await load_balancer.register(worker)
    client = FakeWorkerClient(accepted=False)
    attempt_ids = iter((101, 102))
    scheduler = TaskScheduler(
        load_balancer,
        client,
        uuid4(),
        max_attempts=2,
        attempt_id_factory=lambda: next(attempt_ids),
    )
    batch = make_batch()
    consumer = asyncio.create_task(acknowledge_events(scheduler.persistence_queue))

    await scheduler.register_batch(batch)
    await scheduler.start()
    try:
        async def wait_until_finished_and_released() -> None:
            while (
                batch.tasks[0].status is not TaskStatus.FAILED
                or worker.current_workload != 0
            ):
                await asyncio.sleep(0.001)

        await asyncio.wait_for(wait_until_finished_and_released(), timeout=1)
        assert client.request_count == 2
        assert len(batch.tasks[0].attempts) == 2
        assert batch.tasks[0].attempts[0].id == 101
        assert batch.tasks[0].attempts[1].id == 102
        await scheduler.persistence_queue.join()
    finally:
        await scheduler.stop()
        await scheduler.persistence_queue.put(None)
        await consumer


@pytest.mark.asyncio
async def test_cancel_batch_cancels_running_task_and_persists_state() -> None:
    worker = make_worker()
    load_balancer = RoundRobinLoadBalancer()
    await load_balancer.register(worker)
    client = FakeWorkerClient(block_execution=True)
    scheduler = TaskScheduler(load_balancer, client, uuid4())
    batch = make_batch()
    consumer = asyncio.create_task(acknowledge_events(scheduler.persistence_queue))

    await scheduler.register_batch(batch)
    await scheduler.start()
    try:
        await asyncio.wait_for(client.execute_started.wait(), timeout=0.5)
        cancelled = await scheduler.cancel_batch(batch.id)

        assert cancelled is batch
        assert batch.tasks[0].status is TaskStatus.CANCELLED
        assert batch.tasks[0].attempts[0].status is TaskAttemptStatus.CANCELLED
        assert worker.current_workload == 0
        assert await scheduler.get_batch(batch.id) is batch
        await scheduler.persistence_queue.join()
    finally:
        await scheduler.stop(graceful=False)
        await scheduler.persistence_queue.put(None)
        await consumer


@pytest.mark.asyncio
async def test_attempt_id_must_be_assigned_and_attempt_property_returns_it() -> None:
    batch = make_batch()
    task = batch.tasks[0]

    attempt = task.create_attempt(make_worker().id, attempt_id=777)

    assert attempt.id == 777
    assert task.attempts == [attempt]


@pytest.mark.asyncio
async def test_default_attempt_id_counter_advances_past_restored_attempt_ids() -> None:
    scheduler = TaskScheduler(RoundRobinLoadBalancer(), FakeWorkerClient(), uuid4())
    batch = make_batch()
    batch.tasks[0].attempts.append(
        batch.tasks[0].create_attempt(make_worker().id, attempt_id=900)
    )

    await scheduler.register_batch(batch)

    assert scheduler._allocate_attempt_id() == 901
    assert scheduler._allocate_attempt_id() == 902
