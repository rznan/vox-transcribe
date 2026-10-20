from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from uuid import UUID
from typing import Any

from src.domain.value_objects.enums import (
    TaskAttemptStatus,
    TaskStatus,
    WorkerRuntime,
    WorkerStatus,
)

# ==========================
# Entidades
# ==========================


@dataclass(slots=True)
class TaskAttempt:

    task_id: int
    worker_id: UUID

    status: TaskAttemptStatus

    _id: int | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None

    logs: str | None = None

    @property
    def duration(self):
        if self.started_at and self.finished_at:
            return self.finished_at - self.started_at
        return None

    @property
    def id(self) -> int:
        if self._id == None:
            raise ValueError(
                "Tentativa de acessar o id de uma tentativa não persistida."
            )
        return self._id


@dataclass(slots=True)
class Task:

    status: TaskStatus

    artifact: dict[str, Any]  # TODO: avaliar remover

    filename: str

    size: int

    _batch_id: int | None = None

    _id: int | None = None

    language: str = "pt-br"

    result_text: str | None = None

    attempts: list[TaskAttempt] = field(default_factory=list)

    @property
    def current_attempt(self):
        return self.attempts[-1] if self.attempts else None

    @property
    def id(self) -> int:
        if self._id == None:
            raise ValueError("Tentativa de acessar o id de uma Task não persistida.")
        return self._id

    @property
    def batch_id(self) -> int:
        if self._batch_id == None:
            raise ValueError("Tentativa de acessar o id de uma Task não persistida.")
        return self._batch_id

    def create_attempt(
        self,
        worker_id: UUID,
        attempt_id: int,
    ) -> TaskAttempt:
        """Create an attempt using an ID allocated by the application."""
        if self._id is None:
            raise ValueError("A task precisa estar persistida antes de criar tentativas.")
        if attempt_id < 1:
            raise ValueError("O ID da tentativa deve ser positivo.")

        attempt = TaskAttempt(
            _id=attempt_id,
            task_id=self.id,
            worker_id=worker_id,
            status=TaskAttemptStatus.PENDING,
            started_at=datetime.now(timezone.utc),
        )
        self.attempts.append(attempt)
        return attempt

    def is_finished(self):

        return self.status in {
            TaskStatus.SUCCEEDED,
            TaskStatus.CANCELLED,
            TaskStatus.FAILED,
        }


@dataclass(slots=True)
class Batch:

    created_at: datetime

    _id: int | None = None

    tasks: list[Task] = field(
        default_factory=list
    )  # TODO: permitir nulo para checar se veio vazio do repositório ou realamente não tem tasks

    def cancel_tasks(self):
        for t in self.tasks:
            if t.status not in (TaskStatus.SUCCEEDED, TaskStatus.FAILED):
                t.status = TaskStatus.CANCELLED

    @property
    def completed_tasks(self):
        return sum(task.is_finished() for task in self.tasks)

    @property
    def id(self) -> int:
        if self._id == None:
            raise ValueError("Tentativa de acessar o id de uma Task não persistida.")
        return self._id


@dataclass(slots=True)
class Worker:

    id: UUID

    name: str

    ip: str

    port: int

    runtime: WorkerRuntime

    status: WorkerStatus = WorkerStatus.IDLE

    heartbeat: datetime | None = None

    simultaneous_capacity: int = 1  # TODO: tornar readonly

    current_workload: int = 0

    languages_supported: list[str] = field(default_factory=list)

    def is_available(self):
        if self.current_workload >= self.simultaneous_capacity:
            self.status = WorkerStatus.FULL
        elif self.current_workload > 0:
            self.status = WorkerStatus.BUSY
        else:
            self.status = WorkerStatus.IDLE

        return self.status != WorkerStatus.FULL
