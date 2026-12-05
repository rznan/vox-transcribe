import { env } from "$env/dynamic/private";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { existsSync } from "node:fs";
import { basename, dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type {
  AttemptStatus,
  BatchFull,
  BatchSummary,
  TaskAttempt,
  TaskFull,
  TaskLite,
  TaskStatus,
  Worker,
} from "#lib/types.ts";

type ProtoMessage = Record<string, any>;
type DynamicClient = grpc.Client &
  Record<
    string,
    (
      request: ProtoMessage,
      options: grpc.CallOptions,
      callback: (
        error: grpc.ServiceError | null,
        response: ProtoMessage,
      ) => void,
    ) => grpc.ClientUnaryCall
  >;

const moduleDirectory = dirname(fileURLToPath(import.meta.url));
function findRepositoryRoot(start: string): string | undefined {
  let current = resolve(start);
  while (true) {
    if (existsSync(resolve(current, "grpc/protos/task_service.proto")))
      return current;
    const parent = dirname(current);
    if (parent === current) return undefined;
    current = parent;
  }
}

const repositoryRoot =
  findRepositoryRoot(moduleDirectory) ??
  findRepositoryRoot(process.cwd()) ??
  process.cwd();
const protoDirectory = resolve(
  repositoryRoot,
  env.VOX_PROTO_DIR || "grpc/protos",
);
const target = env.VOX_CORE_GRPC_TARGET || "127.0.0.1:50051";
const configuredRpcTimeout = Number(env.VOX_GRPC_TIMEOUT_MS || "30000");
const rpcTimeoutMs =
  Number.isFinite(configuredRpcTimeout) && configuredRpcTimeout > 0
    ? configuredRpcTimeout
    : 30000;
const pageSize = 100;

const loaderOptions: protoLoader.Options = {
  keepCase: false,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
};

function createClient(
  protoFile: string,
  packageName: string,
  serviceName: string,
): DynamicClient {
  const definition = protoLoader.loadSync(
    resolve(protoDirectory, protoFile),
    loaderOptions,
  );
  const packages = grpc.loadPackageDefinition(definition) as unknown as Record<
    string,
    Record<string, grpc.ServiceClientConstructor>
  >;
  const Service = packages[packageName]?.[serviceName];
  if (!Service)
    throw new Error(
      `gRPC service ${packageName}.${serviceName} was not loaded.`,
    );
  return new Service(
    target,
    grpc.credentials.createInsecure(),
  ) as DynamicClient;
}

let taskClient: DynamicClient | undefined;
let workerClient: DynamicClient | undefined;

function getTaskClient(): DynamicClient {
  return (taskClient ??= createClient(
    "task_service.proto",
    "task_service",
    "TaskGrpcService",
  ));
}

function getWorkerClient(): DynamicClient {
  return (workerClient ??= createClient(
    "worker_admin.proto",
    "worker_admin",
    "WorkerAdminService",
  ));
}

function unary<T>(
  client: DynamicClient,
  method: string,
  request: ProtoMessage,
): Promise<T> {
  return new Promise((resolvePromise, rejectPromise) => {
    const rpc = client[method];
    if (typeof rpc !== "function") {
      rejectPromise(new Error(`gRPC method ${method} is unavailable.`));
      return;
    }
    rpc.call(
      client,
      request,
      { deadline: new Date(Date.now() + rpcTimeoutMs) },
      (error, response) => {
        if (error) rejectPromise(error);
        else resolvePromise(response as T);
      },
    );
  });
}

export function grpcHttpStatus(error: unknown): number {
  const code = (error as { code?: number } | null)?.code;
  if (code === grpc.status.INVALID_ARGUMENT) return 400;
  if (code === grpc.status.NOT_FOUND) return 404;
  if (code === grpc.status.ALREADY_EXISTS) return 409;
  if (code === grpc.status.DEADLINE_EXCEEDED) return 504;
  if (code === grpc.status.UNAVAILABLE) return 503;
  return 502;
}

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : "Core request failed.";
}

function numberValue(value: unknown, label: string): number {
  const result = Number(value);
  if (!Number.isSafeInteger(result)) {
    throw new Error(`${label} is outside the safe integer range.`);
  }
  return result;
}

function enumValue(value: unknown, prefix: string): string {
  const result = String(value ?? "").replace(prefix, "");
  return result === "UNSPECIFIED" ? "UNKNOWN" : result;
}

function timestamp(value: unknown): string | null {
  if (!value || typeof value !== "object") return null;
  const stamp = value as {
    seconds?: string | number | { toString(): string };
    nanos?: number;
  };
  const seconds = Number(stamp.seconds ?? 0);
  const nanos = Number(stamp.nanos ?? 0);
  if (seconds === 0 && nanos === 0) return null;
  return new Date(seconds * 1000 + nanos / 1_000_000).toISOString();
}

function taskLite(message: ProtoMessage): TaskLite {
  return {
    id: numberValue(message.id, "task id"),
    filename: basename(String(message.filename ?? "").replaceAll("\\", "/")),
    status: enumValue(message.status, "TASK_STATUS_") as TaskStatus,
    size: numberValue(message.size, "task size"),
    attemptCount: numberValue(message.attemptCount, "attempt count"),
    language: String(message.language ?? ""),
  };
}

function batchCounts(message: ProtoMessage): BatchSummary {
  return {
    id: numberValue(message.id, "batch id"),
    createdAt: timestamp(message.createdAt) ?? new Date(0).toISOString(),
    totalJobsNumber: numberValue(message.totalJobsNumber, "batch task count"),
    completedJobsNumber: numberValue(
      message.completedJobsNumber,
      "completed task count",
    ),
  };
}

function batchFull(message: ProtoMessage): BatchFull {
  return {
    ...batchCounts(message),
    tasks: (message.tasks ?? []).map(taskLite),
  };
}

function taskFull(message: ProtoMessage): TaskFull {
  const attempts: TaskAttempt[] = (message.attempts ?? []).map(
    (attempt: ProtoMessage) => ({
      id: numberValue(attempt.id, "attempt id"),
      workerId: String(attempt.workerId ?? ""),
      status: enumValue(
        attempt.status,
        "TASK_ATTEMPT_STATUS_",
      ) as AttemptStatus,
      startedAt: timestamp(attempt.startedAt),
      finishedAt: timestamp(attempt.finishedAt),
      logs: String(attempt.logs ?? ""),
    }),
  );
  return {
    ...taskLite(message),
    result: String(message.result ?? ""),
    artifactJson: String(message.artifactJson ?? ""),
    attempts,
  };
}

function worker(message: ProtoMessage): Worker {
  return {
    id: String(message.id ?? ""),
    name: String(message.name ?? ""),
    address: `${message.ip ?? ""}:${message.port ?? 0}`,
    runtime: enumValue(message.runtime, "WORKER_RUNTIME_") as Worker["runtime"],
    status: enumValue(message.status, "WORKER_STATUS_") as Worker["status"],
    workload: numberValue(message.currentWorkload, "worker workload"),
    capacity: numberValue(message.simultaneousCapacity, "worker capacity"),
    languages: (message.languagesSupported ?? []).map(String),
    heartbeat: timestamp(message.heartbeat),
  };
}

async function getBatch(batchId: number): Promise<BatchFull> {
  const response = await unary<ProtoMessage>(getTaskClient(), "getBatch", {
    batchId: String(batchId),
  });
  return batchFull(response.batch);
}

export const coreClient = {
  async listWorkers(): Promise<Worker[]> {
    const all: Worker[] = [];
    for (let offset = 0; ; offset += pageSize) {
      const response = await unary<ProtoMessage>(
        getWorkerClient(),
        "listWorkers",
        {
          limit: pageSize,
          offset,
        },
      );
      const page = (response.workers ?? []).map(worker);
      all.push(...page);
      if (page.length < pageSize) return all;
    }
  },

  async listBatches(): Promise<BatchFull[]> {
    const summaries: BatchSummary[] = [];
    for (let offset = 0; ; offset += pageSize) {
      const response = await unary<ProtoMessage>(
        getTaskClient(),
        "listBatches",
        {
          limit: pageSize,
          offset,
        },
      );
      const page = (response.batches ?? []).map(batchCounts);
      summaries.push(...page);
      if (page.length < pageSize) break;
    }

    const batches: BatchFull[] = [];
    for (let start = 0; start < summaries.length; start += 10) {
      const page = summaries.slice(start, start + 10);
      batches.push(
        ...(await Promise.all(page.map((batch) => getBatch(batch.id)))),
      );
    }
    return batches;
  },

  async getTask(taskId: number): Promise<TaskFull> {
    const response = await unary<ProtoMessage>(getTaskClient(), "getTask", {
      taskId: String(taskId),
    });
    return taskFull(response.task);
  },

  async cancelBatch(batchId: number): Promise<BatchSummary> {
    const response = await unary<ProtoMessage>(getTaskClient(), "cancelBatch", {
      batchId: String(batchId),
    });
    return batchCounts(response.batch);
  },

  async deleteBatch(batchId: number): Promise<void> {
    const response = await unary<ProtoMessage>(getTaskClient(), "deleteBatch", {
      batchId: String(batchId),
    });
    if (!response.success)
      throw new Error(`Core did not delete batch ${batchId}.`);
  },

  async submitBatch(
    language: string,
    uploads: { path: string; originalFilename: string; size: number }[],
  ): Promise<{ batchId: number }> {
    const tasks = uploads.map((file) => ({
      // The core worker opens Task.filename directly as a local filesystem path.
      filename: file.path,
      size: String(file.size),
      language,
      artifactJson: JSON.stringify({
        path: file.path,
        original_filename: file.originalFilename,
      }),
    }));
    const response = await unary<ProtoMessage>(getTaskClient(), "submitBatch", {
      tasks,
    });
    return { batchId: numberValue(response.batchId, "batch id") };
  },

  async getBatch(batchId: number): Promise<BatchFull> {
    return getBatch(batchId);
  },

  temporaryDirectory(): string {
    return resolve(
      repositoryRoot,
      env.VOX_SHARED_TEMP_DIR || ".vox-shared-tmp",
    );
  },
};
