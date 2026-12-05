import type { RequestHandler } from "@sveltejs/kit";
import { coreClient } from "#lib/server/core-client.ts";
import { failure } from "#lib/server/http.ts";

export const GET: RequestHandler = async () => {
  try {
    return Response.json(await coreClient.listWorkers());
  } catch (error) {
    return failure(error);
  }
};
