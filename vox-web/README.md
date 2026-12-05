# VoX Web

SvelteKit interface for the local VoX Transcribe workspace. The UI talks through the `VoxClient` interface in `src/lib/types.ts`; its HTTP implementation calls SvelteKit endpoints, and those endpoints call the core over gRPC. The in-memory `mockClient` remains available for isolated UI work.

## Development

```sh
npm install
npm run dev
```

## Client contract

The UI expects a client that lists workers and `BatchFull`-shaped batch records containing only lite tasks, fetches full task details on demand, cancels/deletes batches, submits browser `File` objects, and returns Markdown download payloads. `src/lib/types.ts` mirrors the Lite/Full protobuf split. The server adapter builds batch records from `ListBatches` plus `GetBatch`, and calls `GetTask` only for selected tasks and requested downloads.

The SvelteKit endpoints use `@grpc/grpc-js` and `@grpc/proto-loader` to load `grpc/protos/task_service.proto` and `worker_admin.proto` on the server. Configure `VOX_CORE_GRPC_TARGET` to the core's reachable address (the default is `127.0.0.1:50051`). `VOX_PROTO_DIR` may point to the proto directory; a relative value is resolved from the repository root. In a packaged deployment that does not include the repository tree, set `VOX_PROTO_DIR` to the absolute directory containing both proto files.

File uploads are written under `VOX_SHARED_TEMP_DIR` (default `.vox-shared-tmp` at the repository root). The core and workers must be able to read that same absolute filesystem path because the core opens the submitted `filename` directly. For separate containers, mount the same host directory at the same path in all containers and set `VOX_SHARED_TEMP_DIR` to that absolute path. The core does not currently use `UPLOAD_DIR` for task file access. Files are retained after submission because the scheduler may process them later; define a retention policy before enabling long-running production use.

The multipart endpoint streams incoming files to disk. `VOX_MAX_UPLOAD_BYTES` caps the total upload size, and `BODY_SIZE_LIMIT` configures the Node adapter request cap; keep the latter slightly larger to account for multipart headers. Production runs on Node 22.12 or later with `npm run build` followed by `npm start`. `npm start` loads the repository `.env` file when present.

## Refresh reconciliation

`reconcileById` keeps the current array and entity objects for IDs that still exist, updating their fields from each snapshot and removing entities absent from the new snapshot. Batch reconciliation updates lite tasks by ID; task detail reconciliation also retains attempt objects by ID. The Svelte lists use keyed `each` blocks, while navigation stores selected batch and task IDs. A refresh therefore preserves selection when the selected entities still exist and clears navigation only when they disappear.

Batch progress uses only `total_jobs_number` and `completed_jobs_number` equivalents. The task detail pane fetches and displays full task data, including the attempts table. Cancel and delete actions request browser confirmation before invoking the client.

The mock periodically advances one task to demonstrate an incremental update. Mock file submission records a representative temporary path in `artifactJson`; it does not upload files or write to disk.
