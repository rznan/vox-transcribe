import type { RequestHandler } from "@sveltejs/kit";
import { coreClient } from "#lib/server/core-client.ts";
import { failure, positiveId } from "#lib/server/http.ts";

export const GET: RequestHandler = async ({ params }) => {
  try {
    const batchId = positiveId(params.batchId, "batch id");
    const batch = await coreClient.getBatch(batchId);
    const tasks = await Promise.all(
      batch.tasks.map((task) => coreClient.getTask(task.id)),
    );
    const content = tasks
      .filter((task) => task.result)
      .map((task) => `# ${task.filename}\n\n${task.result}`)
      .join("\n\n---\n\n");

    if (!content) throw new Error(`Batch ${batch.id} has no available results`);
    return Response.json({ filename: `batch-${batchId}-results.md`, content });
  } catch (error) {
    return failure(error);
  }
};
