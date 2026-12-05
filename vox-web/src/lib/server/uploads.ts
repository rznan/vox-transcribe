import { env } from "$env/dynamic/private";
import Busboy from "@fastify/busboy";
import { randomUUID } from "node:crypto";
import { createWriteStream } from "node:fs";
import { mkdir, rm } from "node:fs/promises";
import { basename, dirname, resolve, sep } from "node:path";
import { Readable, Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import type { BusboyHeaders, BusboyInstance } from "@fastify/busboy";
import { coreClient } from "#lib/server/core-client.ts";

export class HttpError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

export interface SavedUpload {
  path: string;
  originalFilename: string;
  size: number;
}

function uploadDirectory(): string {
  return coreClient.temporaryDirectory();
}

function safeUploadName(name: string): string {
  const originalName = basename(name.replaceAll("\\", "/"));
  const safeName = originalName
    .replace(/[<>:"/\\|?*\u0000-\u001f]/g, "_")
    .replace(/[. ]+$/g, "");
  if (!safeName)
    throw new HttpError("A selected file has an invalid name.", 400);
  // Prefix Windows device names such as CON and NUL while preserving normal names.
  return /^(con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)/i.test(safeName)
    ? `file-${safeName}`
    : safeName;
}

export async function saveUploadedFiles(
  request: Request,
): Promise<{ language: string; uploads: SavedUpload[] }> {
  const contentType = request.headers.get("content-type") ?? "";
  if (!contentType.toLowerCase().startsWith("multipart/form-data")) {
    throw new HttpError("Expected a multipart file upload.", 415);
  }
  if (!request.body) throw new HttpError("Upload body is empty.", 400);

  const maxTotalBytes = Number(
    env.VOX_MAX_UPLOAD_BYTES || 2 * 1024 * 1024 * 1024,
  );
  if (!Number.isSafeInteger(maxTotalBytes) || maxTotalBytes <= 0) {
    throw new HttpError(
      "VOX_MAX_UPLOAD_BYTES must be a positive integer.",
      500,
    );
  }

  const baseDirectory = uploadDirectory();
  const saved: SavedUpload[] = [];
  const transfers: Promise<void>[] = [];
  let totalBytes = 0;
  let language = "";
  let fileCount = 0;
  let streamError: unknown;

  let parser: BusboyInstance;
  try {
    parser = Busboy({
      headers: Object.fromEntries(request.headers) as BusboyHeaders,
      limits: { fileSize: maxTotalBytes, files: 100, fields: 10, parts: 110 },
    });
  } catch (error) {
    throw new HttpError(
      error instanceof Error ? error.message : "Malformed multipart upload.",
      400,
    );
  }

  const parsed = new Promise<void>((resolvePromise, rejectPromise) => {
    parser.once("finish", resolvePromise);
    parser.once("error", (error: Error) =>
      rejectPromise(streamError ?? new HttpError(error.message, 400)),
    );
  });

  parser.on("field", (fieldName, value, _nameTruncated, valueTruncated) => {
    if (fieldName === "language") {
      if (valueTruncated) {
        streamError = new HttpError("Language field is too long.", 400);
        parser.destroy(streamError as Error);
      } else {
        language = value;
      }
    }
  });

  parser.on("filesLimit", () => {
    streamError = new HttpError("A batch can contain at most 100 files.", 413);
    parser.destroy(streamError as Error);
  });
  parser.on("fieldsLimit", () => {
    streamError = new HttpError("Too many upload fields.", 400);
    parser.destroy(streamError as Error);
  });
  parser.on("partsLimit", () => {
    streamError = new HttpError("Too many multipart parts.", 400);
    parser.destroy(streamError as Error);
  });

  parser.on("file", (fieldName, fileStream, filename) => {
    if (fieldName !== "files") {
      fileStream.resume();
      return;
    }
    if (!filename) {
      streamError = new HttpError("An uploaded file has no filename.", 400);
      fileStream.resume();
      return;
    }

    fileCount += 1;
    let safeName: string;
    try {
      safeName = safeUploadName(filename);
    } catch (error) {
      streamError = error;
      fileStream.resume();
      return;
    }
    const directory = resolve(baseDirectory, randomUUID());
    const destination = resolve(directory, safeName);
    if (!destination.startsWith(`${directory}${sep}`)) {
      streamError = new HttpError("Invalid uploaded file name.", 400);
      fileStream.resume();
      return;
    }

    const transfer = (async () => {
      await mkdir(directory, { recursive: true });
      const savedUpload = {
        path: destination,
        originalFilename: basename(filename),
        size: 0,
      };
      saved.push(savedUpload);
      const byteLimit = new Transform({
        transform(chunk: Buffer, _encoding, callback) {
          totalBytes += chunk.length;
          if (totalBytes > maxTotalBytes) {
            callback(
              new HttpError(
                `Selected files exceed the ${maxTotalBytes} byte upload limit.`,
                413,
              ),
            );
            return;
          }
          savedUpload.size += chunk.length;
          callback(null, chunk);
        },
      });
      await pipeline(
        fileStream,
        byteLimit,
        createWriteStream(destination, { flags: "wx" }),
      );
      if (fileStream.truncated) {
        throw new HttpError(
          `File ${savedUpload.originalFilename} exceeds the upload limit.`,
          413,
        );
      }
    })();

    transfers.push(transfer);
    transfer.catch((error: unknown) => {
      streamError ??= error;
      parser.destroy(
        error instanceof Error ? error : new Error("Upload failed."),
      );
    });
  });

  try {
    Readable.fromWeb(request.body as ReadableStream<Uint8Array>).pipe(parser);
    await parsed;
    const transferResults = await Promise.allSettled(transfers);
    const rejectedTransfer = transferResults.find(
      (result): result is PromiseRejectedResult => result.status === "rejected",
    );
    if (streamError) throw streamError;
    if (rejectedTransfer) throw rejectedTransfer.reason;
    if (!language.trim())
      throw new HttpError("Choose a transcription language.", 400);
    if (!fileCount) throw new HttpError("Choose at least one audio file.", 400);
    return { language, uploads: saved };
  } catch (error) {
    await Promise.allSettled(transfers);
    await removeSavedUploads(baseDirectory, saved);
    throw streamError ?? error;
  }
}

export async function removeSavedUploads(
  baseDirectory: string,
  uploads: SavedUpload[],
): Promise<void> {
  const root = resolve(baseDirectory);
  for (const upload of uploads) {
    const directory = resolve(dirname(upload.path));
    if (directory.startsWith(`${root}${sep}`)) {
      await rm(directory, { recursive: true, force: true }).catch(
        () => undefined,
      );
    }
  }
}
