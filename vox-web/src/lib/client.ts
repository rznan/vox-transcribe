import type {
  BatchFull,
  BatchInput,
  BatchSummary,
  DownloadPayload,
  TaskFull,
  TaskLite,
  VoxClient,
  Worker,
} from "./types";

const workers: Worker[] = [
  {
    id: "worker-01",
    name: "studio-gpu-01",
    address: "192.168.1.21:50052",
    runtime: "GPU",
    status: "BUSY",
    workload: 2,
    capacity: 4,
    languages: ["en", "pt-br", "es"],
    heartbeat: "2026-12-02T18:14:00Z",
  },
  {
    id: "worker-02",
    name: "studio-cpu-02",
    address: "192.168.1.22:50052",
    runtime: "CPU",
    status: "IDLE",
    workload: 0,
    capacity: 2,
    languages: ["en", "pt-br"],
    heartbeat: "2026-12-02T18:14:03Z",
  },
  {
    id: "worker-03",
    name: "render-node-03",
    address: "192.168.1.23:50052",
    runtime: "GPU",
    status: "FULL",
    workload: 4,
    capacity: 4,
    languages: ["en", "es"],
    heartbeat: "2026-12-02T18:13:58Z",
  },
];

const fullTasks = new Map<number, TaskFull>([
  [
    8801,
    {
      id: 8801,
      filename: "interview-product.mp3",
      status: "RUNNING",
      size: 42800000,
      attemptCount: 1,
      language: "en",
      result: "",
      artifactJson: '{\n  "path": "C:/vox-tmp/interview-product.mp3"\n}',
      attempts: [
        {
          id: 9011,
          workerId: "worker-01",
          status: "RUNNING",
          startedAt: "2026-12-02T17:33:00Z",
          finishedAt: null,
          logs: "Transcription started.",
        },
      ],
    },
  ],
  [
    8802,
    {
      id: 8802,
      filename: "research-notes.wav",
      status: "SUCCEEDED",
      size: 12800000,
      attemptCount: 1,
      language: "en",
      result:
        "The study began with a review of the existing customer feedback. The team identified three themes and agreed to validate them in the next round of interviews.",
      artifactJson: '{\n  "path": "C:/vox-tmp/research-notes.wav"\n}',
      attempts: [
        {
          id: 9012,
          workerId: "worker-02",
          status: "SUCCESS",
          startedAt: "2026-12-02T17:35:00Z",
          finishedAt: "2026-12-02T17:36:42Z",
          logs: "Completed successfully.",
        },
      ],
    },
  ],
  [
    8803,
    {
      id: 8803,
      filename: "weekly-sync.m4a",
      status: "QUEUED",
      size: 7200000,
      attemptCount: 0,
      language: "pt-br",
      result: "",
      artifactJson: '{\n  "path": "C:/vox-tmp/weekly-sync.m4a"\n}',
      attempts: [],
    },
  ],
  [
    8792,
    {
      id: 8792,
      filename: "planning-session.wav",
      status: "SUCCEEDED",
      size: 21200000,
      attemptCount: 1,
      language: "pt-br",
      result:
        "Vamos começar pela pauta. Temos três decisões para fechar hoje e uma dependência com o time de operações.",
      artifactJson: '{\n  "path": "C:/vox-tmp/planning-session.wav"\n}',
      attempts: [
        {
          id: 9001,
          workerId: "worker-02",
          status: "SUCCESS",
          startedAt: "2026-12-02T15:09:00Z",
          finishedAt: "2026-12-02T15:11:17Z",
          logs: "Completed successfully.",
        },
      ],
    },
  ],
  [
    8793,
    {
      id: 8793,
      filename: "customer-call.mp3",
      status: "FAILED",
      size: 11100000,
      attemptCount: 2,
      language: "en",
      result: "",
      artifactJson: '{\n  "path": "C:/vox-tmp/customer-call.mp3"\n}',
      attempts: [
        {
          id: 9002,
          workerId: "worker-01",
          status: "FAILED",
          startedAt: "2026-12-02T15:10:00Z",
          finishedAt: "2026-12-02T15:10:15Z",
          logs: "Audio decoder failed.",
        },
        {
          id: 9003,
          workerId: "worker-03",
          status: "FAILED",
          startedAt: "2026-12-02T15:12:00Z",
          finishedAt: "2026-12-02T15:12:11Z",
          logs: "Retry failed: unsupported audio stream.",
        },
      ],
    },
  ],
  [
    8770,
    {
      id: 8770,
      filename: "demo-session.mp3",
      status: "CANCELLED",
      size: 9400000,
      attemptCount: 1,
      language: "en",
      result: "",
      artifactJson: '{\n  "path": "C:/vox-tmp/demo-session.mp3"\n}',
      attempts: [
        {
          id: 8990,
          workerId: "worker-02",
          status: "CANCELLED",
          startedAt: "2026-12-01T11:21:00Z",
          finishedAt: "2026-12-01T11:22:00Z",
          logs: "Batch cancelled.",
        },
      ],
    },
  ],
]);

const lite = (id: number): TaskLite => {
  const {
    id: taskId,
    filename,
    status,
    size,
    attemptCount,
    language,
  } = fullTasks.get(id)!;
  return { id: taskId, filename, status, size, attemptCount, language };
};

let batches: BatchFull[] = [
  {
    id: 1042,
    createdAt: "2026-12-02T17:32:00Z",
    totalJobsNumber: 3,
    completedJobsNumber: 1,
    tasks: [lite(8801), lite(8802), lite(8803)],
  },
  {
    id: 1041,
    createdAt: "2026-12-02T15:08:00Z",
    totalJobsNumber: 2,
    completedJobsNumber: 2,
    tasks: [lite(8792), lite(8793)],
  },
  {
    id: 1039,
    createdAt: "2026-12-01T11:20:00Z",
    totalJobsNumber: 1,
    completedJobsNumber: 1,
    tasks: [lite(8770)],
  },
];

let refreshCount = 0;
const wait = () => new Promise((resolve) => setTimeout(resolve, 180));
const terminal = new Set(["CANCELLED", "FAILED", "SUCCEEDED"]);

function refreshCounts(batch: BatchFull): void {
  batch.completedJobsNumber = batch.tasks.filter((task) =>
    terminal.has(task.status),
  ).length;
}

function downloadable(task: TaskFull): string {
  if (!task.result)
    throw new Error(`Task ${task.id} has no available results.`);
  return task.result;
}

export const mockClient: VoxClient = {
  async listWorkers() {
    await wait();
    return structuredClone(workers);
  },
  async listBatches(): Promise<BatchFull[]> {
    await wait();
    refreshCount += 1;
    // Simulate the core advancing a task; the UI consumes the resulting count fields.
    if (refreshCount % 2 === 0) {
      const task = fullTasks.get(8801);
      const batch = batches.find((item) => item.id === 1042);
      if (task && batch) {
        task.status = "SUCCEEDED";
        task.result =
          "The interview covered product goals, launch timing, and the next steps for the research team.";
        task.attempts[0].status = "SUCCESS";
        task.attempts[0].finishedAt = new Date().toISOString();
        const index = batch.tasks.findIndex((item) => item.id === task.id);
        batch.tasks[index] = lite(task.id);
        refreshCounts(batch);
      }
    }
    return structuredClone(batches);
  },
  async getTask(taskId) {
    await wait();
    const task = fullTasks.get(taskId);
    if (!task) throw new Error(`Task ${taskId} was not found.`);
    return structuredClone(task);
  },
  async cancelBatch(batchId) {
    await wait();
    const batch = batches.find((item) => item.id === batchId);
    if (!batch) throw new Error(`Batch ${batchId} was not found.`);
    for (const liteTask of batch.tasks) {
      const task = fullTasks.get(liteTask.id);
      if (task && !["SUCCEEDED", "FAILED"].includes(task.status)) {
        task.status = "CANCELLED";
        for (const attempt of task.attempts) {
          if (attempt.status === "PENDING" || attempt.status === "RUNNING") {
            attempt.status = "CANCELLED";
            attempt.finishedAt = new Date().toISOString();
          }
        }
        Object.assign(liteTask, lite(task.id));
      }
    }
    refreshCounts(batch);
    return structuredClone({
      id: batch.id,
      createdAt: batch.createdAt,
      totalJobsNumber: batch.totalJobsNumber,
      completedJobsNumber: batch.completedJobsNumber,
    });
  },
  async deleteBatch(batchId) {
    await wait();
    const index = batches.findIndex((item) => item.id === batchId);
    if (index < 0) throw new Error(`Batch ${batchId} was not found.`);
    for (const task of batches[index].tasks) fullTasks.delete(task.id);
    batches.splice(index, 1);
  },
  async submitBatch(input: BatchInput) {
    await wait();
    const batchId = Math.max(...batches.map((batch) => batch.id), 1000) + 1;
    const tasks = input.files.map((file, index): TaskLite => {
      const id = batchId * 10 + index;
      fullTasks.set(id, {
        id,
        filename: file.name,
        status: "QUEUED",
        size: file.size,
        attemptCount: 0,
        language: input.language,
        result: "",
        artifactJson: JSON.stringify(
          { path: `C:/vox-tmp/${file.name}` },
          null,
          2,
        ),
        attempts: [],
      });
      return lite(id);
    });
    batches = [
      {
        id: batchId,
        createdAt: new Date().toISOString(),
        totalJobsNumber: tasks.length,
        completedJobsNumber: 0,
        tasks,
      },
      ...batches,
    ];
    return { batchId };
  },
  async downloadTask(taskId): Promise<DownloadPayload> {
    const task = await this.getTask(taskId);
    return {
      filename: `${task.filename.replace(/\.[^.]+$/, "")}.md`,
      content: downloadable(task),
    };
  },
  async downloadBatch(batchId): Promise<DownloadPayload> {
    await wait();
    const batch = batches.find((item) => item.id === batchId);
    if (!batch) throw new Error(`Batch ${batchId} was not found.`);
    const batchSnapshot = structuredClone(batch);
    const details = await Promise.all(
      batchSnapshot.tasks.map((task) => this.getTask(task.id)),
    );

    const text = details
      .filter((task) => task.result && task.result.trim().length > 0)
      .map((task) => `# ${task.filename}\n\n${downloadable(task)}`)
      .join("\n\n---\n\n");

    if (!text)
      throw new Error(
        `Batch ${batchId} currently has no downloadable results.`,
      );

    return {
      filename: `batch-${batchId}-results.md`,
      content: text,
    };
  },
};

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, init);
  if (!response.ok) {
    let message = `${response.status} ${response.statusText}`;
    try {
      const body = (await response.json()) as { error?: string };
      if (body.error) message = body.error;
    } catch {
      // Keep the status text when an endpoint did not return JSON.
    }
    throw new Error(message);
  }
  if (response.status === 204) return undefined as T;
  return (await response.json()) as T;
}

/** Browser adapter; the SvelteKit server translates these requests to gRPC. */
export const voxClient: VoxClient = {
  listWorkers: () => requestJson<Worker[]>("/api/workers"),
  listBatches: () => requestJson<BatchFull[]>("/api/batches"),
  getTask: (taskId) => requestJson<TaskFull>(`/api/tasks/${taskId}`),
  cancelBatch: (batchId) =>
    requestJson<BatchSummary>(`/api/batches/${batchId}/cancel`, {
      method: "POST",
    }),
  deleteBatch: (batchId) =>
    requestJson<void>(`/api/batches/${batchId}`, { method: "DELETE" }),
  async submitBatch(input) {
    const form = new FormData();
    form.set("language", input.language);
    for (const file of input.files) form.append("files", file, file.name);
    return requestJson<{ batchId: number }>("/api/batches", {
      method: "POST",
      body: form,
    });
  },
  downloadTask: (taskId) =>
    requestJson<DownloadPayload>(`/api/download/tasks/${taskId}`),
  downloadBatch: (batchId) =>
    requestJson<DownloadPayload>(`/api/download/batches/${batchId}`),
};

export function saveDownload(payload: DownloadPayload): void {
  const url = URL.createObjectURL(
    new Blob([payload.content], { type: "text/markdown;charset=utf-8" }),
  );
  const link = document.createElement("a");
  link.href = url;
  link.download = payload.filename;
  link.click();
  URL.revokeObjectURL(url);
}
