from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, create_autospec
from uuid import uuid4

import grpc
import pytest

from src.domain.entities import Worker
from src.domain.interfaces.services import WorkerService
from src.domain.value_objects.enums import WorkerRuntime, WorkerStatus
from src.transport.grpc.generated import worker_admin_pb2 as pb2
from src.transport.grpc.mappers import (
    worker_domain_to_admin_proto,
    workers_domain_to_admin_proto,
)
from src.transport.grpc.services import WorkerAdminServiceImpl


class MockRpcError(Exception):
    pass


@pytest.fixture
def worker():
    return Worker(
        id=uuid4(),
        name="worker-1",
        ip="127.0.0.1",
        port=50051,
        runtime=WorkerRuntime.GPU,
        status=WorkerStatus.OFFLINE,
        heartbeat=datetime(2026, 1, 1, tzinfo=timezone.utc),
        simultaneous_capacity=4,
        current_workload=2,
        languages_supported=["pt-br", "en"],
    )


def test_worker_admin_mapper_preserves_fields_and_optional_heartbeat(worker):
    proto = worker_domain_to_admin_proto(worker)
    assert proto.id == str(worker.id)
    assert proto.runtime == pb2.WORKER_RUNTIME_GPU
    assert proto.status == pb2.WORKER_STATUS_OFFLINE
    assert proto.heartbeat.ToDatetime(tzinfo=timezone.utc) == worker.heartbeat
    assert list(proto.languages_supported) == worker.languages_supported

    worker.heartbeat = None
    proto = workers_domain_to_admin_proto([worker])
    assert len(proto.workers) == 1
    assert not proto.workers[0].HasField("heartbeat")


@pytest.fixture
def service():
    return create_autospec(WorkerService, instance=True)


@pytest.fixture
def servicer(service):
    return WorkerAdminServiceImpl(service)


@pytest.fixture
def context():
    ctx = MagicMock(spec=grpc.aio.ServicerContext)
    ctx.abort = AsyncMock(side_effect=MockRpcError)
    return ctx


@pytest.mark.asyncio
async def test_list_workers_populated_and_empty(servicer, service, worker, context):
    service.list_workers.return_value = [worker]
    response = await servicer.ListWorkers(
        pb2.ListWorkersRequestProto(limit=10, offset=20), context
    )
    assert [item.id for item in response.workers] == [str(worker.id)]
    service.list_workers.assert_awaited_once_with(limit=10, offset=20)

    service.list_workers.return_value = []
    response = await servicer.ListWorkers(pb2.ListWorkersRequestProto(), context)
    assert not response.workers
    service.list_workers.assert_awaited_with(limit=100, offset=0)


@pytest.mark.asyncio
async def test_disconnect_success_and_not_found(servicer, service, context):
    worker_id = uuid4()
    service.shutdown_worker.return_value = True
    response = await servicer.DisconnectWorker(
        pb2.DisconnectWorkerRequestProto(worker_id=str(worker_id)), context
    )
    assert response.success
    service.shutdown_worker.assert_awaited_once_with(worker_id)

    service.shutdown_worker.return_value = False
    with pytest.raises(MockRpcError):
        await servicer.DisconnectWorker(
            pb2.DisconnectWorkerRequestProto(worker_id=str(worker_id)), context
        )
    context.abort.assert_awaited_with(
        grpc.StatusCode.NOT_FOUND, f"Worker {worker_id} não encontrado."
    )


@pytest.mark.asyncio
async def test_disconnect_invalid_uuid_and_internal_error(servicer, service, context):
    with pytest.raises(MockRpcError):
        await servicer.DisconnectWorker(
            pb2.DisconnectWorkerRequestProto(worker_id="bad"), context
        )
    context.abort.assert_awaited_with(
        grpc.StatusCode.INVALID_ARGUMENT, "worker_id is not a valid UUID"
    )

    service.shutdown_worker.side_effect = RuntimeError("backend failure")
    with pytest.raises(MockRpcError):
        await servicer.DisconnectWorker(
            pb2.DisconnectWorkerRequestProto(worker_id=str(uuid4())), context
        )
    assert context.abort.await_args.args[0] == grpc.StatusCode.INTERNAL
