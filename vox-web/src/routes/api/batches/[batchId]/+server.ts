import type { RequestHandler } from "@sveltejs/kit";
import { coreClient } from "#lib/server/core-client.ts";
import { failure, positiveId } from "#lib/server/http.ts";

export const DELETE: RequestHandler = async ({ params }) => {
  try {
    const id = positiveId(params.batchId, "batch id");
    await coreClient.deleteBatch(id);
    return new Response(null, { status: 204 });
  } catch (error) {
    return failure(error);
  }
};
