# VoX Web

SvelteKit interface for the local VoX Transcribe workspace. This first phase uses an in-memory mock client; the UI talks only through the `VoxClient` interface in `src/lib/types.ts`.

## Development

```sh
npm install
npm run dev
```

## Client contract

The UI expects a client that can list workers and batches, fetch batch/task details, submit a batch of browser `File` objects, and return Markdown download payloads. `src/lib/client.ts` implements that contract with mock data. Replace the mock at the composition point after the TypeScript server and gRPC adapter are ready; view components should continue to use the same contract.

## Refresh reconciliation

`reconcileById` keeps the current array and entity objects for IDs that still exist, updating their fields from each snapshot and removing entities absent from the new snapshot. Batch reconciliation updates child tasks by ID too. The Svelte lists use keyed `each` blocks, while navigation stores selected batch and task IDs. A refresh therefore preserves selection when the selected entities still exist and clears navigation only when they disappear.

The mock periodically advances one task to demonstrate an incremental update. Mock file submission records a representative temporary path in `artifactJson`; it does not upload files or write to disk.
