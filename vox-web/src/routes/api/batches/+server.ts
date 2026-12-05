import type { RequestHandler } from "@sveltejs/kit";
import { coreClient } from "#lib/server/core-client.ts";
import { failure } from "#lib/server/http.ts";
import { removeSavedUploads, saveUploadedFiles } from "#lib/server/uploads.ts";

export const GET: RequestHandler = async () => {
  try {
    return Response.json(await coreClient.listBatches());
  } catch (error) {
    return failure(error);
  }
};

export const POST: RequestHandler = async ({ request }) => {
  let saved: { path: string; originalFilename: string; size: number }[] = [];
  try {
    const upload = await saveUploadedFiles(request);
    saved = upload.uploads;
    const result = await coreClient.submitBatch(upload.language, upload.uploads);
    return Response.json(result, { status: 201 });
  } catch (error) {
    if (saved.length) {
      await removeSavedUploads(coreClient.temporaryDirectory(), saved);
    }
    return failure(error);
  }
};
