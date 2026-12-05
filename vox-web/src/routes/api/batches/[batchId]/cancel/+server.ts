import type { RequestHandler } from "@sveltejs/kit";
import { coreClient } from "#lib/server/core-client.ts";
import { failure, positiveId } from "#lib/server/http.ts";

export const POST: RequestHandler = async ({ params }) => {
  try {
    const id = positiveId(params.batchId, "batch id");
    return Response.json(await coreClient.cancelBatch(id));
  } catch (error) {
    return failure(error);
  }
};
