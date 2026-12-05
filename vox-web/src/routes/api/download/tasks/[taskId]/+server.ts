import type { RequestHandler } from "@sveltejs/kit";
import { coreClient } from "#lib/server/core-client.ts";
import { failure, positiveId } from "#lib/server/http.ts";

export const GET: RequestHandler = async ({ params }) => {
  try {
    const task = await coreClient.getTask(positiveId(params.taskId, "task id"));
    if (task.status != "SUCCEEDED")
      throw new Error(`Task ${task.id} has no available results`);
    return Response.json({
      filename: `${task.filename.replace(/\.[^.]+$/, "")}.md`,
      content: task.result,
    });
  } catch (error) {
    return failure(error);
  }
};
