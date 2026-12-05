import type { RequestHandler } from "@sveltejs/kit";
import { coreClient } from "#lib/server/core-client.ts";
import { failure, positiveId } from "#lib/server/http.ts";

export const GET: RequestHandler = async ({ params }) => {
  try {
    const id = positiveId(params.taskId, "task id");
    return Response.json(await coreClient.getTask(id));
  } catch (error) {
    return failure(error);
  }
};
