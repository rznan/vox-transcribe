import { errorMessage, grpcHttpStatus } from "#lib/server/core-client.ts";
import { HttpError } from "#lib/server/uploads.ts";

export function failure(error: unknown): Response {
  const systemCode = (error as NodeJS.ErrnoException | null)?.code;
  const status =
    error instanceof HttpError
      ? error.status
      : systemCode === "ENOSPC"
        ? 507
        : typeof systemCode === "string"
          ? 500
          : grpcHttpStatus(error);
  return Response.json({ error: errorMessage(error) }, { status });
}

export function positiveId(value: string, label: string): number {
  const id = Number(value);
  if (!Number.isSafeInteger(id) || id <= 0) {
    throw new HttpError(`Invalid ${label}.`, 400);
  }
  return id;
}
