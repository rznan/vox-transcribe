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

export interface Task {
  id: number;
  filename: string;
  status: TaskStatus;
  size: number;
  attemptCount: number;
  language: string;
  result: string | null;
  artifactJson: string;
}

export interface Batch {
  id: number;
  createdAt: string;
  tasks: Task[];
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
  listBatches(): Promise<Batch[]>;
  getBatch(batchId: number): Promise<Batch>;
  getTask(taskId: number): Promise<Task>;
  submitBatch(input: BatchInput): Promise<{ batchId: number }>;
  downloadTask(taskId: number): Promise<DownloadPayload>;
  downloadBatch(batchId: number): Promise<DownloadPayload>;
}

export function batchStatus(batch: Batch): string {
  if (
    batch.tasks.some((task) =>
      ["RUNNING", "ASSIGNED", "REQUEUED"].includes(task.status),
    )
  )
    return "Processing";
  if (
    batch.tasks.length &&
    batch.tasks.every((task) => task.status === "CANCELLED")
  )
    return "Cancelled";
  if (batch.tasks.some((task) => task.status === "FAILED")) return "Failed";
  if (
    batch.tasks.length &&
    batch.tasks.every((task) => task.status === "SUCCEEDED")
  )
    return "Completed";
  return "Queued";
}
