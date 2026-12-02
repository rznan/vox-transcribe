import asyncio
import os
import signal
from contextlib import AsyncExitStack
from dataclasses import dataclass
from uuid import UUID, uuid4

import grpc
from dotenv import load_dotenv

from src.application.scheduler.load_balancer import RoundRobinLoadBalancer
from src.application.scheduler.task_scheduler import TaskScheduler
from src.application.services.task_service import TaskServiceImpl
from src.application.services.worker_service import WorkerServiceImpl
from src.infrastructure.persistence.database import Database, DatabaseConfig
from src.infrastructure.persistence.repository_factory import (
    SQLAlchemyRepositoryFactory,
)
from src.transport.grpc.generated import (
    core_worker_internal_communication_pb2_grpc as worker_pb2_grpc,
)
from src.transport.grpc.generated import task_service_pb2_grpc
from src.transport.grpc.services import MasterNodeServiceImpl, TaskGrpcServiceImpl, WorkerAdminServiceImpl
from src.transport.grpc.worker_client import GrpcWorkerClient
from src.transport.grpc.generated import worker_admin_pb2_grpc


@dataclass(slots=True)
class CoreComponents:
    """Agrupa os componentes necessários para a execução do Core."""

    database: Database
    load_balancer: RoundRobinLoadBalancer
    task_service: TaskServiceImpl
    worker_service: WorkerServiceImpl
    grpc_server: grpc.aio.Server
    bind_address: str


def _install_shutdown_handlers(stop_event: asyncio.Event) -> None:
    """
    Configura os sinais responsáveis pelo encerramento da aplicação.

    Ao receber SIGINT (Ctrl+C) ou SIGTERM, sinaliza o evento assíncrono
    utilizado para iniciar o processo de encerramento.
    """
    loop = asyncio.get_running_loop()

    shutdown_signals = [signal.SIGINT]

    if hasattr(signal, "SIGTERM"):
        shutdown_signals.append(signal.SIGTERM)

    for shutdown_signal in shutdown_signals:
        try:
            loop.add_signal_handler(shutdown_signal, stop_event.set)
        except NotImplementedError:
            # Event loops do Windows podem não implementar add_signal_handler.
            signal.signal(
                shutdown_signal,
                lambda _signum, _frame: loop.call_soon_threadsafe(
                    stop_event.set
                ),
            )


def _create_database() -> Database:
    """
    Cria a instância do banco de dados a partir das variáveis de ambiente.

    Returns:
        Database: Instância responsável pelo gerenciamento da conexão
        e das operações de persistência.
    """
    config = DatabaseConfig(
        driver=os.getenv("DB_DRIVER", "postgresql+asyncpg"),
        username=os.getenv("DB_USERNAME"),
        password=os.getenv("DB_PASSWORD"),
        database_name=os.getenv("DB_DATABASE_NAME"),
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT", "5432")),
    )

    return Database(config)


def _create_grpc_server(
    task_service: TaskServiceImpl,
    worker_service: WorkerServiceImpl,
    master_id: UUID,
) -> tuple[grpc.aio.Server, str]:
    """
    Configura o servidor gRPC e registra seus serviços.

    Args:
        task_service: Serviço responsável pelo gerenciamento de tarefas.
        worker_service: Serviço responsável pelo gerenciamento dos workers.
        master_id: Identificador único da instância master.

    Returns:
        tuple[grpc.aio.Server, str]: Servidor gRPC configurado e endereço
        utilizado para disponibilizar os serviços.

    Raises:
        RuntimeError: Caso não seja possível abrir o endereço configurado.
    """
    grpc_server = grpc.aio.server()

    worker_pb2_grpc.add_MasterNodeServiceServicer_to_server(
        MasterNodeServiceImpl(worker_service, master_id),
        grpc_server,
    )

    task_service_pb2_grpc.add_TaskGrpcServiceServicer_to_server(
        TaskGrpcServiceImpl(task_service),
        grpc_server,
    )

    worker_admin_pb2_grpc.add_WorkerAdminServiceServicer_to_server(
        WorkerAdminServiceImpl(worker_service),
        grpc_server
    )

    bind_address = os.getenv("CORE_GRPC_ADDRESS", "0.0.0.0:50051")

    if grpc_server.add_insecure_port(bind_address) == 0:
        raise RuntimeError(
            f"Não foi possível abrir o endereço gRPC {bind_address}."
        )

    return grpc_server, bind_address


def _create_core_components(
    database: Database,
    master_id: UUID,
) -> CoreComponents:
    """
    Instancia e conecta os componentes internos da aplicação.

    Configura a camada de persistência, comunicação com os workers,
    balanceamento de carga, escalonamento de tarefas e serviços gRPC.

    Args:
        database: Instância do banco de dados.
        master_id: Identificador único da instância master.

    Returns:
        CoreComponents: Conjunto de componentes configurados para execução.
    """
    repository_factory = SQLAlchemyRepositoryFactory(database)

    worker_client = GrpcWorkerClient(
        processing_request_timeout=float(
            os.getenv("PROCESSING_REQUEST_TIMEOUT", "5")
        ),
        task_execution_timeout=float(
            os.getenv("TASK_EXECUTION_TIMEOUT", "1800")
        ),
    )

    load_balancer = RoundRobinLoadBalancer(
        heartbeat_interval=float(os.getenv("HEARTBEAT_INTERVAL", "10")),
        heartbeat_timeout=float(os.getenv("HEARTBEAT_TIMEOUT", "30")),
    )

    scheduler = TaskScheduler(
        load_balancer,
        worker_client,
        master_id=master_id,
        max_attempts=int(os.getenv("TASK_MAX_ATTEMPTS", "2")),
        max_concurrent_tasks=int(os.getenv("MAX_CONCURRENT_TASKS", "32")),
        shutdown_timeout=float(os.getenv("SHUTDOWN_TIMEOUT", "30")),
    )

    task_service = TaskServiceImpl(
        repository_factory,
        scheduler,
        persistence_retries=int(os.getenv("PERSISTENCE_RETRIES", "3")),
    )

    worker_service = WorkerServiceImpl(
        repository_factory,
        load_balancer,
    )

    grpc_server, bind_address = _create_grpc_server(
        task_service,
        worker_service,
        master_id,
    )

    return CoreComponents(
        database=database,
        load_balancer=load_balancer,
        task_service=task_service,
        worker_service=worker_service,
        grpc_server=grpc_server,
        bind_address=bind_address,
    )


async def _start_core_services(
    components: CoreComponents,
    shutdown_stack: AsyncExitStack,
) -> None:
    """
    Inicializa os serviços do Core e registra suas rotinas de encerramento.

    Os callbacks são registrados somente após a inicialização bem-sucedida
    de cada componente. Como o AsyncExitStack executa os callbacks em ordem
    inversa, os serviços são encerrados na ordem correta.

    Args:
        components: Componentes que compõem a aplicação.
        shutdown_stack: Gerenciador responsável pelo encerramento dos
            componentes inicializados.
    """
    await components.database.create_tables()

    await components.worker_service.restore_known_workers()

    await components.load_balancer.start()
    shutdown_stack.push_async_callback(components.load_balancer.stop)

    await components.task_service.start()
    shutdown_stack.push_async_callback(
        components.task_service.stop,
        graceful=True,
    )

    await components.grpc_server.start()
    shutdown_stack.push_async_callback(
        components.grpc_server.stop,
        grace=5,
    )


async def main() -> None:
    """
    Inicializa e executa o processo principal do Core.

    Carrega as configurações, instancia os componentes, inicia os serviços
    e aguarda uma solicitação de encerramento.
    """
    load_dotenv()

    master_id = uuid4()
    stop_event = asyncio.Event()

    _install_shutdown_handlers(stop_event)

    database = _create_database()

    try:
        async with AsyncExitStack() as shutdown_stack:
            # O banco é o primeiro recurso registrado e, portanto,
            # será o último a ser encerrado.
            shutdown_stack.push_async_callback(database.close)

            components = _create_core_components(database, master_id)

            await _start_core_services(components, shutdown_stack)

            print(
                f"Core iniciado em {components.bind_address}. "
                "Pressione Ctrl+C para encerrar."
            )

            await stop_event.wait()

    finally:
        print("Core finalizado.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        # Fallback caso o Ctrl+C ocorra antes da instalação dos handlers.
        print("Core interrompido.")
