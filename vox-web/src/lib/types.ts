export type View = "home" | "workers" | "batches" | "new";
export type TaskStatus =
  | "SUBMITTED"
  | "QUEUED"
  | "ASSIGNED"
  | "RUNNING"
  | "CANCEL_REQUESTED"
  | "CANCELLED"
  | "SUCCEEDED"
  | "FAILED"
  | "REQUEUED";

export type AttemptStatus =
  | "PENDING"
  | "RUNNING"
  | "SUCCESS"
  | "FAILED"
  | "TIMED_OUT"
  | "CANCELLED";

export interface Worker {
  id: string;
  name: string;
  address: string;
  runtime: "CPU" | "GPU";
  status: "IDLE" | "BUSY" | "FULL" | "OFFLINE";
  workload: number;
  capacity: number;
  languages: string[];
  heartbeat: string | null;
}

/** UI equivalent of TaskLiteProto. */
export interface TaskLite {
  id: number;
  filename: string;
  status: TaskStatus;
  size: number;
  attemptCount: number;
  language: string;
}

export interface TaskAttempt {
  id: number;
  workerId: string;
  status: AttemptStatus;
  startedAt: string | null;
  finishedAt: string | null;
  logs: string;
}

/** UI equivalent of TaskFullProto, fetched only when a task is opened. */
export interface TaskFull extends TaskLite {
  result: string;
  artifactJson: string;
  attempts: TaskAttempt[];
}

/** Common protobuf batch fields. */
export interface BatchCounts {
  id: number;
  createdAt: string;
  totalJobsNumber: number;
  completedJobsNumber: number;
}

/** UI equivalent of BatchLiteProto. */
export interface BatchSummary extends BatchCounts {}

/** UI equivalent of BatchFullProto: counts plus lite task items. */
export interface BatchFull extends BatchCounts {
  tasks: TaskLite[];
}

export interface BatchInput {
  language: string;
  files: File[];
}

export interface DownloadPayload {
  filename: string;
  content: string;
}

/** Stable UI-facing contract shared by mock and future server-backed clients. */
export interface VoxClient {
  listWorkers(): Promise<Worker[]>;
  /** Returns BatchFull-shaped rows; the server adapter may hydrate them from ListBatches + GetBatch. */
  listBatches(): Promise<BatchFull[]>;
  getTask(taskId: number): Promise<TaskFull>;
  cancelBatch(batchId: number): Promise<BatchSummary>;
  deleteBatch(batchId: number): Promise<void>;
  submitBatch(input: BatchInput): Promise<{ batchId: number }>;
  downloadTask(taskId: number): Promise<DownloadPayload>;
  downloadBatch(batchId: number): Promise<DownloadPayload>;
}

export function batchProgress(batch: BatchCounts): number {
  if (batch.totalJobsNumber <= 0) return 0;
  return Math.min(
    100,
    Math.round((batch.completedJobsNumber / batch.totalJobsNumber) * 100),
  );
}

export function batchProgressLabel(batch: BatchCounts): string {
  if (batch.totalJobsNumber === 0) return "No tasks";
  return batch.completedJobsNumber >= batch.totalJobsNumber
    ? "Complete"
    : "In progress";
}
