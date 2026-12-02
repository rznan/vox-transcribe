import type {
  Batch,
  BatchInput,
  DownloadPayload,
  Task,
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

let batches: Batch[] = [
  {
    id: 1042,
    createdAt: "2026-12-02T17:32:00Z",
    tasks: [
      {
        id: 8801,
        filename: "interview-product.mp3",
        status: "RUNNING",
        size: 42800000,
        attemptCount: 1,
        language: "en",
        result: null,
        artifactJson: '{\n  "path": "C:/vox-tmp/interview-product.mp3"\n}',
      },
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
      },
      {
        id: 8803,
        filename: "weekly-sync.m4a",
        status: "QUEUED",
        size: 7200000,
        attemptCount: 0,
        language: "pt-br",
        result: null,
        artifactJson: '{\n  "path": "C:/vox-tmp/weekly-sync.m4a"\n}',
      },
    ],
  },
  {
    id: 1041,
    createdAt: "2026-12-02T15:08:00Z",
    tasks: [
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
      },
      {
        id: 8793,
        filename: "customer-call.mp3",
        status: "FAILED",
        size: 11100000,
        attemptCount: 2,
        language: "en",
        result: null,
        artifactJson: '{\n  "path": "C:/vox-tmp/customer-call.mp3"\n}',
      },
    ],
  },
  {
    id: 1039,
    createdAt: "2026-12-01T11:20:00Z",
    tasks: [
      {
        id: 8770,
        filename: "demo-session.mp3",
        status: "CANCELLED",
        size: 9400000,
        attemptCount: 1,
        language: "en",
        result: null,
        artifactJson: '{\n  "path": "C:/vox-tmp/demo-session.mp3"\n}',
      },
    ],
  },
];

let refreshCount = 0;
const wait = () => new Promise((resolve) => setTimeout(resolve, 180));

function downloadable(task: Task): string {
  return task.result ?? "";
}

export const mockClient: VoxClient = {
  async listWorkers() {
    await wait();
    return structuredClone(workers);
  },
  async listBatches() {
    await wait();
    refreshCount += 1;
    // Demonstrate server snapshots changing while existing UI objects are reconciled.
    if (refreshCount % 2 === 0) {
      const firstBatch = batches.find((batch) => batch.id === 1042);
      const firstTask = firstBatch?.tasks.find((task) => task.id === 8801);
      if (firstTask)
        ((firstTask.status = "SUCCEEDED"),
          (firstTask.result =
            "The interview covered product goals, launch timing, and the next steps for the research team."));
    }
    return structuredClone(batches);
  },
  async getBatch(batchId) {
    await wait();
    const batch = batches.find((item) => item.id === batchId);
    if (!batch) throw new Error(`Batch ${batchId} was not found.`);
    return structuredClone(batch);
  },
  async getTask(taskId) {
    await wait();
    const task = batches
      .flatMap((batch) => batch.tasks)
      .find((item) => item.id === taskId);
    if (!task) throw new Error(`Task ${taskId} was not found.`);
    return structuredClone(task);
  },
  async submitBatch(input: BatchInput) {
    await wait();
    const batchId = Math.max(...batches.map((batch) => batch.id), 1000) + 1;
    const newTasks: Task[] = input.files.map((file, index) => ({
      id: batchId * 10 + index,
      filename: file.name,
      status: "QUEUED",
      size: file.size,
      attemptCount: 0,
      language: input.language,
      result: null,
      artifactJson: JSON.stringify(
        { path: `C:/vox-tmp/${file.name}` },
        null,
        2,
      ),
    }));
    batches = [
      { id: batchId, createdAt: new Date().toISOString(), tasks: newTasks },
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
    const batch = await this.getBatch(batchId);
    return {
      filename: `batch-${batchId}-results.md`,
      content: batch.tasks
        .filter((task) => task.result)
        .map((task) => `# ${task.filename}\n\n${downloadable(task)}`)
        .join("\n\n---\n\n"),
    };
  },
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
