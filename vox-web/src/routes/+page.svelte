<script lang="ts">
    import { Badge, Button } from "@sveltestrap/sveltestrap";
    import { voxClient, saveDownload } from "#lib/client.ts";
    import {
        reconcileById,
        reconcileBatchInPlace,
        reconcileTaskInPlace,
    } from "#lib/reconcile.ts";
    import {
        batchProgress,
        batchProgressLabel,
        type BatchFull,
        type TaskFull,
        type TaskLite,
        type View,
        type Worker,
    } from "#lib/types.ts";

    const navItems: { key: View; label: string }[] = [
        { key: "home", label: "Home" },
        { key: "workers", label: "Workers" },
        { key: "batches", label: "Batches" },
        { key: "new", label: "New batch" },
    ];

    let view: View = $state("home");
    let workers: Worker[] = $state([]);
    let batches: BatchFull[] = $state([]);
    let selectedBatchId: number | null = $state(null);
    let selectedTaskId: number | null = $state(null);
    let selectedTask: TaskFull | null = $state(null);
    let loading = $state(false);
    let loadingTask = $state(false);
    let submitting = $state(false);
    let error: string | null = $state(null);
    let language = $state("en");
    let files: File[] = $state([]);
    let fileInput: HTMLInputElement;
    let notice: string | null = $state(null);

    let selectedBatch = $derived(
        batches.find((batch) => batch.id === selectedBatchId) ?? null,
    );
    let succeededCount = $derived(
        batches
            .flatMap((batch) => batch.tasks)
            .filter((task) => task.status === "SUCCEEDED").length,
    );
    let runningCount = $derived(
        batches
            .flatMap((batch) => batch.tasks)
            .filter((task) => task.status === "RUNNING").length,
    );

    function navigate(next: View) {
        view = next;
        error = null;
        if (next === "workers") void refreshWorkers();
        if (next === "batches") void refreshBatches();
    }

    async function refreshWorkers() {
        loading = true;
        error = null;
        try {
            reconcileById(workers, await voxClient.listWorkers());
        } catch (cause) {
            error =
                cause instanceof Error
                    ? cause.message
                    : "Could not refresh workers.";
        } finally {
            loading = false;
        }
    }

    async function refreshBatches() {
        loading = true;
        error = null;
        try {
            const snapshots = await voxClient.listBatches();
            reconcileById(batches, snapshots, reconcileBatchInPlace);
            if (
                selectedBatchId !== null &&
                !batches.some((batch) => batch.id === selectedBatchId)
            ) {
                selectedBatchId = null;
                selectedTaskId = null;
                selectedTask = null;
            } else if (selectedTaskId !== null && selectedBatch) {
                const selectedTaskStillExists = selectedBatch.tasks.some(
                    (task) => task.id === selectedTaskId,
                );
                if (!selectedTaskStillExists) {
                    selectedTaskId = null;
                    selectedTask = null;
                } else {
                    const selectedTaskIdSnapshot = selectedTaskId;
                    const taskSnapshot = await voxClient.getTask(
                        selectedTaskIdSnapshot,
                    );
                    if (selectedTaskId === taskSnapshot.id) {
                        selectedTask = reconcileTaskInPlace(
                            selectedTask,
                            taskSnapshot,
                        );
                    }
                }
            }
        } catch (cause) {
            error =
                cause instanceof Error
                    ? cause.message
                    : "Could not refresh batches.";
        } finally {
            loading = false;
        }
    }

    function openBatch(batch: BatchFull) {
        selectedBatchId = batch.id;
        selectedTaskId = null;
        selectedTask = null;
    }

    function closeBatchDetails() {
        selectedBatchId = null;
        selectedTaskId = null;
        selectedTask = null;
    }

    function handleWindowKeydown(event: KeyboardEvent) {
        if (
            event.key === "Escape" &&
            view === "batches" &&
            selectedBatchId !== null
        ) {
            closeBatchDetails();
        }
    }

    async function openTask(task: TaskLite) {
        selectedTaskId = task.id;
        selectedTask = null;
        loadingTask = true;
        try {
            const snapshot = await voxClient.getTask(task.id);
            if (selectedTaskId === task.id) {
                selectedTask = reconcileTaskInPlace(selectedTask, snapshot);
            }
        } catch (cause) {
            error =
                cause instanceof Error
                    ? cause.message
                    : "Could not load task details.";
        } finally {
            if (selectedTaskId === task.id) loadingTask = false;
        }
    }

    async function cancelSelectedBatch() {
        if (selectedBatchId === null) return;
        const batchId = selectedBatchId;
        if (!window.confirm(`Cancel batch #${batchId}?`)) return;
        try {
            const updated = await voxClient.cancelBatch(batchId);
            const existing = batches.find((batch) => batch.id === updated.id);
            if (existing) Object.assign(existing, updated);
            if (selectedBatchId === batchId) {
                selectedTaskId = null;
                selectedTask = null;
            }
            await refreshBatches();
        } catch (cause) {
            error =
                cause instanceof Error
                    ? cause.message
                    : "Could not cancel batch.";
        }
    }

    async function deleteSelectedBatch() {
        if (selectedBatchId === null) return;
        const batchId = selectedBatchId;
        if (!window.confirm(`Delete batch #${batchId}? This cannot be undone.`))
            return;
        try {
            await voxClient.deleteBatch(batchId);
            if (selectedBatchId === batchId) {
                selectedBatchId = null;
                selectedTaskId = null;
                selectedTask = null;
            }
            await refreshBatches();
        } catch (cause) {
            error =
                cause instanceof Error
                    ? cause.message
                    : "Could not delete batch.";
        }
    }

    async function downloadTask(taskId: number) {
        try {
            saveDownload(await voxClient.downloadTask(taskId));
        } catch (cause) {
            error = cause instanceof Error ? cause.message : "Download failed.";
        }
    }

    async function downloadAll(batchId: number) {
        try {
            saveDownload(await voxClient.downloadBatch(batchId));
        } catch (cause) {
            error = cause instanceof Error ? cause.message : "Download failed.";
        }
    }

    async function submitBatch() {
        if (!files.length) return;
        submitting = true;
        error = null;
        try {
            const result = await voxClient.submitBatch({ language, files });
            files = [];
            if (fileInput) fileInput.value = "";
            notice = `Batch #${result.batchId} was added to the queue.`;
            await refreshBatches();
            selectedBatchId = result.batchId;
            selectedTaskId = null;
            navigate("batches");
        } catch (cause) {
            error =
                cause instanceof Error
                    ? cause.message
                    : "Could not submit batch.";
        } finally {
            submitting = false;
        }
    }

    function onFilesChange(event: Event) {
        const input = event.currentTarget as HTMLInputElement;
        files = [...(input.files ?? [])];
    }

    function statusColor(status: string): string {
        if (["SUCCEEDED", "SUCCESS", "Completed", "IDLE"].includes(status))
            return "success";
        if (["RUNNING", "Processing", "BUSY"].includes(status))
            return "primary";
        if (["FAILED", "TIMED_OUT", "OFFLINE"].includes(status))
            return "danger";
        if (["CANCELLED", "Cancelled"].includes(status)) return "secondary";
        if (status === "FULL") return "warning";
        return "info";
    }

    function prettyStatus(status: string): string {
        return (
            status.charAt(0) +
            status.slice(1).toLowerCase().replaceAll("_", " ")
        );
    }

    function formatDate(date: string): string {
        return new Intl.DateTimeFormat(undefined, {
            dateStyle: "medium",
            timeStyle: "short",
        }).format(new Date(date));
    }

    function formatSize(size: number): string {
        return (
            new Intl.NumberFormat(undefined, {
                maximumFractionDigits: 1,
            }).format(size / 1_000_000) + " MB"
        );
    }
</script>

<svelte:head>
    <title>VoX Transcribe</title>
    <meta name="description" content="Local batch transcription workspace" />
</svelte:head>

<svelte:window onkeydown={handleWindowKeydown} />

<div class="app-shell">
    <header class="topbar">
        <nav
            class="navbar navbar-expand-md container-fluid px-4 px-lg-5 py-3"
            aria-label="Main navigation"
        >
            <a
                class="navbar-brand d-flex align-items-center gap-2 me-5"
                href="#home"
                onclick={() => navigate("home")}
            >
                <span class="brand-mark">V</span><span class="fw-bold text-dark"
                    >VoX <span class="text-primary">Transcribe</span></span
                >
            </a>
            <div class="navbar-nav flex-row flex-wrap gap-2 gap-md-3">
                {#each navItems as item (item.key)}
                    <button
                        class:active={view === item.key}
                        class="nav-link btn btn-link px-2"
                        onclick={() => navigate(item.key)}>{item.label}</button
                    >
                {/each}
            </div>
            <div
                class="ms-auto d-none d-lg-flex align-items-center gap-2 small text-secondary"
            >
                <span class="status-dot text-success"></span>Local workspace
            </div>
        </nav>
    </header>

    <main class="page-wrap" class:batch-page={view === "batches"}>
        {#if error}
            <div
                class="alert alert-danger d-flex justify-content-between align-items-center"
                role="alert"
            >
                <span>{error}</span><button
                    class="btn-close"
                    aria-label="Dismiss"
                    onclick={() => (error = null)}
                ></button>
            </div>
        {/if}
        {#if notice}
            <div
                class="alert alert-success d-flex justify-content-between align-items-center"
                role="status"
            >
                <span>{notice}</span><button
                    class="btn-close"
                    aria-label="Dismiss"
                    onclick={() => (notice = null)}
                ></button>
            </div>
        {/if}

        {#if view === "home"}
            <div class="row align-items-center g-5 mb-5">
                <div class="col-lg-7">
                    <div class="eyebrow mb-3">Transcription workspace</div>
                    <h1 class="page-title display-4 mb-3">
                        Hello, there<br />
                    </h1>
                    <p class="muted fs-5 mb-0" style="max-width: 560px">
                        Submit recordings in batches, follow progress across
                        workers, and download transcripts when they’re ready.
                    </p>
                </div>
                <div class="row-lg-5">
                    <div class="surface p-5 p-md-3 mb-4">
                        <div class="eyebrow mb-3">Workspace snapshot</div>
                        <div class="row g-3">
                            <div class="col-12 col-md-3">
                                <div class="stat-card surface">
                                    <div class="stat-value">
                                        {batches.length}
                                    </div>
                                    <div class="stat-label">Batches</div>
                                </div>
                            </div>
                            <div class="col-12 col-md-3">
                                <div class="stat-card surface">
                                    <div class="stat-value">
                                        {workers.length || "—"}
                                    </div>
                                    <div class="stat-label">Workers loaded</div>
                                </div>
                            </div>
                            <div class="col-12 col-md-3">
                                <div class="stat-card surface">
                                    <div class="stat-value">{runningCount}</div>
                                    <div class="stat-label">In progress</div>
                                </div>
                            </div>
                            <div class="col-12 col-md-3">
                                <div class="stat-card surface">
                                    <div class="stat-value">
                                        {succeededCount}
                                    </div>
                                    <div class="stat-label">
                                        Tasks completed
                                    </div>
                                </div>
                            </div>
                        </div>
                    </div>

                    <div class="d-flex gap-2 flex-wrap">
                        <Button
                            color="primary"
                            class="px-4"
                            onclick={() => navigate("new")}
                            >Create a batch</Button
                        >
                        <Button
                            color="light"
                            class="px-4 border"
                            onclick={() => navigate("batches")}
                            >View batches</Button
                        >
                    </div>
                </div>
            </div>
        {:else if view === "workers"}
            <div
                class="d-flex justify-content-between align-items-end flex-wrap gap-3 mb-4"
            >
                <div>
                    <div class="eyebrow mb-2">Compute pool</div>
                    <h1 class="page-title h2 mb-1">Workers</h1>
                    <p class="muted mb-0">
                        Connected machines available to process tasks.
                    </p>
                </div>
                <Button
                    color="light"
                    class="border"
                    disabled={loading}
                    onclick={refreshWorkers}
                    >{loading ? "Refreshing…" : "↻ Refresh"}</Button
                >
            </div>
            <div class="surface p-2 p-md-3">
                <div class="table-responsive">
                    <table class="table table-hover mb-0">
                        <thead
                            ><tr
                                ><th>Worker</th><th>Address</th><th>Runtime</th
                                ><th>Status</th><th>Load</th><th>Languages</th
                                ><th>Last heartbeat</th></tr
                            ></thead
                        >
                        <tbody>
                            {#each workers as worker (worker.id)}
                                <tr
                                    ><td class="fw-semibold">{worker.name}</td
                                    ><td class="font-monospace small"
                                        >{worker.address}</td
                                    ><td>{worker.runtime}</td><td
                                        ><Badge
                                            color={statusColor(worker.status)}
                                            pill
                                            ><span class="status-dot"
                                            ></span>{prettyStatus(
                                                worker.status,
                                            )}</Badge
                                        ></td
                                    ><td
                                        >{worker.workload} / {worker.capacity}</td
                                    ><td>{worker.languages.join(", ")}</td><td
                                        class="text-secondary small"
                                        >{worker.heartbeat
                                            ? formatDate(worker.heartbeat)
                                            : "—"}</td
                                    ></tr
                                >
                            {:else}<tr
                                    ><td colspan="7"
                                        ><div class="empty-state">
                                            No worker data loaded. Refresh to
                                            sync with the core.
                                        </div></td
                                    ></tr
                                >{/each}
                        </tbody>
                    </table>
                </div>
            </div>
        {:else if view === "batches"}
            <div
                class="d-flex justify-content-between align-items-end flex-wrap gap-3 mb-4"
            >
                <div>
                    <div class="eyebrow mb-2">Task activity</div>
                    <h1 class="page-title h2 mb-1">Batches</h1>
                    <p class="muted mb-0">
                        Browse batch progress and open individual task details.
                    </p>
                </div>
                <Button
                    color="light"
                    class="border"
                    disabled={loading}
                    onclick={refreshBatches}
                    >{loading ? "Refreshing…" : "↻ Refresh"}</Button
                >
            </div>
            <div class="surface batch-layout">
                <div class="row g-0 h-100">
                    <aside class="col-md-4 col-lg-3 batch-sidebar">
                        <div
                            class="p-3 border-bottom d-flex align-items-center justify-content-between"
                        >
                            <span class="fw-bold">All batches</span><span
                                class="text-secondary small"
                                >{batches.length}</span
                            >
                        </div>
                        {#each batches as batch (batch.id)}
                            <button
                                class="batch-item"
                                class:selected={selectedBatchId === batch.id}
                                onclick={() => openBatch(batch)}
                            >
                                <div
                                    class="d-flex justify-content-between align-items-center mb-2"
                                >
                                    <span class="fw-bold"
                                        >Batch #{batch.id}</span
                                    >
                                    <Badge
                                        color={batch.totalJobsNumber === 0
                                            ? "secondary"
                                            : batch.completedJobsNumber >=
                                                batch.totalJobsNumber
                                              ? "success"
                                              : "primary"}
                                        pill>{batchProgressLabel(batch)}</Badge
                                    >
                                </div>
                                <div class="small text-secondary">
                                    {batch.totalJobsNumber} tasks · {formatDate(
                                        batch.createdAt,
                                    )}
                                </div>
                                <div class="small text-secondary mt-1">
                                    {batch.completedJobsNumber} / {batch.totalJobsNumber}
                                    complete
                                </div>
                                <div
                                    class="progress mt-2"
                                    role="progressbar"
                                    aria-label="Batch progress"
                                    aria-valuenow={batchProgress(batch)}
                                    aria-valuemin="0"
                                    aria-valuemax="100"
                                >
                                    <div
                                        class="progress-bar"
                                        style={`width: ${batchProgress(batch)}%`}
                                    ></div>
                                </div>
                            </button>
                        {:else}<div class="p-4 small text-secondary">
                                No batches. Create one to get started.
                            </div>{/each}
                    </aside>
                    <section
                        class="col-md-8 col-lg-9 detail-pane"
                        class:mobile-open={selectedBatchId !== null}
                        aria-label="Batch details"
                    >
                        <div class="mobile-detail-header">
                            <button
                                class="btn btn-link px-0 text-decoration-none"
                                onclick={closeBatchDetails}
                            >← Batch list</button>
                            <button
                                class="btn-close"
                                aria-label="Close batch details"
                                onclick={closeBatchDetails}
                            ></button>
                        </div>
                        {#if loadingTask}
                            <div class="empty-state">Loading task details…</div>
                        {:else if selectedTask}
                            <div class="mb-4">
                                <button
                                    class="btn btn-link px-0 text-decoration-none"
                                    onclick={() => {
                                        selectedTaskId = null;
                                        selectedTask = null;
                                    }}
                                    >← Back to batch #{selectedBatchId}</button
                                >
                            </div>
                            <div
                                class="d-flex justify-content-between flex-wrap gap-3 align-items-start mb-4"
                            >
                                <div>
                                    <div class="eyebrow mb-2">
                                        Task #{selectedTask.id}
                                    </div>
                                    <h2 class="page-title h3 mb-2">
                                        {selectedTask.filename}
                                    </h2>
                                    <Badge
                                        color={statusColor(selectedTask.status)}
                                        pill
                                        >{prettyStatus(
                                            selectedTask.status,
                                        )}</Badge
                                    >
                                </div>
                                <Button
                                    color="primary"
                                    outline
                                    onclick={() =>
                                        downloadTask(selectedTask!.id)}
                                    >↓ Download .md</Button
                                >
                            </div>
                            <div class="row g-3 mb-4">
                                <div class="col-sm-4">
                                    <div class="surface stat-card">
                                        <div class="stat-label">Language</div>
                                        <div class="fw-semibold mt-1">
                                            {selectedTask.language}
                                        </div>
                                    </div>
                                </div>
                                <div class="col-sm-4">
                                    <div class="surface stat-card">
                                        <div class="stat-label">File size</div>
                                        <div class="fw-semibold mt-1">
                                            {formatSize(selectedTask.size)}
                                        </div>
                                    </div>
                                </div>
                                <div class="col-sm-4">
                                    <div class="surface stat-card">
                                        <div class="stat-label">Attempts</div>
                                        <div class="fw-semibold mt-1">
                                            {selectedTask.attemptCount}
                                        </div>
                                    </div>
                                </div>
                            </div>
                            <div class="surface p-4 mb-3">
                                <h3 class="h6 fw-bold">Transcription result</h3>
                                <p class="mb-0" style="white-space: pre-wrap">
                                    {selectedTask.result ||
                                        "No result is available for this task yet."}
                                </p>
                            </div>
                            <div class="surface p-4">
                                <h3 class="h6 fw-bold">Artifact JSON</h3>
                                <pre
                                    class="artifact-field mb-0 text-secondary"><code
                                        >{selectedTask.artifactJson ||
                                            "{}"}</code
                                    ></pre>
                            </div>
                            <div class="surface p-4 mt-3">
                                <h3 class="h6 fw-bold">Attempts</h3>
                                <div class="table-responsive">
                                    <table
                                        class="table table-hover align-middle mb-0"
                                    >
                                        <thead
                                            ><tr
                                                ><th>Attempt</th><th>Worker</th
                                                ><th>Status</th><th>Started</th
                                                ><th>Finished</th><th>Logs</th
                                                ></tr
                                            ></thead
                                        >
                                        <tbody>
                                            {#each selectedTask.attempts as attempt (attempt.id)}
                                                <tr>
                                                    <td>#{attempt.id}</td>
                                                    <td
                                                        class="font-monospace small"
                                                        >{attempt.workerId ||
                                                            "—"}</td
                                                    >
                                                    <td
                                                        ><Badge
                                                            color={statusColor(
                                                                attempt.status,
                                                            )}
                                                            pill
                                                            >{prettyStatus(
                                                                attempt.status,
                                                            )}</Badge
                                                        ></td
                                                    >
                                                    <td class="small"
                                                        >{attempt.startedAt
                                                            ? formatDate(
                                                                  attempt.startedAt,
                                                              )
                                                            : "—"}</td
                                                    >
                                                    <td class="small"
                                                        >{attempt.finishedAt
                                                            ? formatDate(
                                                                  attempt.finishedAt,
                                                              )
                                                            : "—"}</td
                                                    >
                                                    <td class="small"
                                                        >{attempt.logs ||
                                                            "—"}</td
                                                    >
                                                </tr>
                                            {:else}
                                                <tr
                                                    ><td
                                                        colspan="6"
                                                        class="text-center text-secondary py-4"
                                                        >No attempts recorded.</td
                                                    ></tr
                                                >
                                            {/each}
                                        </tbody>
                                    </table>
                                </div>
                            </div>
                        {:else if selectedBatch}
                            <div
                                class="d-flex justify-content-between align-items-start flex-wrap gap-3 mb-4"
                            >
                                <div>
                                    <div class="eyebrow mb-2">
                                        Batch details
                                    </div>
                                    <h2 class="page-title h3 mb-2">
                                        Batch #{selectedBatch.id}
                                    </h2>
                                    <div class="small text-secondary">
                                        Created {formatDate(
                                            selectedBatch.createdAt,
                                        )} · {selectedBatch.totalJobsNumber} tasks
                                        · {selectedBatch.completedJobsNumber} complete
                                    </div>
                                </div>
                                <div class="d-flex flex-wrap gap-2">
                                    <Button
                                        color="primary"
                                        outline
                                        onclick={() =>
                                            downloadAll(selectedBatch!.id)}
                                        >↓ Download all (.md)</Button
                                    >
                                    <Button
                                        color="warning"
                                        outline
                                        onclick={cancelSelectedBatch}
                                        >Cancel batch</Button
                                    >
                                    <Button
                                        color="danger"
                                        outline
                                        onclick={deleteSelectedBatch}
                                        >Delete batch</Button
                                    >
                                </div>
                            </div>
                            <div class="table-responsive">
                                <table class="table table-hover align-middle">
                                    <thead
                                        ><tr
                                            ><th>Task</th><th>Status</th><th
                                                >Language</th
                                            ><th>Size</th><th>Attempts</th><th
                                            ></th></tr
                                        ></thead
                                    >
                                    <tbody
                                        >{#each selectedBatch.tasks as task (task.id)}<tr
                                            >
                                                <td
                                                    ><button
                                                        class="task-link"
                                                        onclick={() =>
                                                            openTask(task)}
                                                        >{task.filename}</button
                                                    >
                                                    <div
                                                        class="small text-secondary"
                                                    >
                                                        #{task.id}
                                                    </div></td
                                                >
                                                <td
                                                    ><Badge
                                                        color={statusColor(
                                                            task.status,
                                                        )}
                                                        pill
                                                        >{prettyStatus(
                                                            task.status,
                                                        )}</Badge
                                                    ></td
                                                ><td>{task.language}</td><td
                                                    >{formatSize(task.size)}</td
                                                ><td>{task.attemptCount}</td><td
                                                    class="text-end"
                                                    ><Button
                                                        color="light"
                                                        size="sm"
                                                        class="border"
                                                        onclick={() =>
                                                            downloadTask(
                                                                task.id,
                                                            )}>Download</Button
                                                    ></td
                                                >
                                            </tr>{:else}<tr
                                                ><td
                                                    colspan="6"
                                                    class="text-center text-secondary py-5"
                                                    >This batch has no tasks.</td
                                                ></tr
                                            >{/each}</tbody
                                    >
                                </table>
                            </div>
                        {:else}
                            <div class="empty-state">
                                <div>
                                    <div class="display-6 mb-2">⌁</div>
                                    <h2 class="h5 text-dark">Select a batch</h2>
                                    <p class="mb-0">
                                        Choose a batch from the sidebar to see
                                        its tasks.
                                    </p>
                                </div>
                            </div>
                        {/if}
                    </section>
                </div>
            </div>
        {:else}
            <div class="mb-4">
                <div class="eyebrow mb-2">Submit work</div>
                <h1 class="page-title h2 mb-1">New batch</h1>
                <p class="muted mb-0">
                    Choose a language and add audio files to the queue.
                </p>
            </div>
            <div class="row g-4">
                <div class="col-lg-8">
                    <div class="surface p-4 p-md-5">
                        <div class="mb-4">
                            <label for="language" class="form-label fw-semibold"
                                >Language</label
                            ><select
                                id="language"
                                class="form-select"
                                bind:value={language}
                                ><option value="en">English</option><option
                                    value="pt-br">Portuguese (Brazil)</option
                                ><option value="es">Spanish</option><option
                                    value="auto">Auto detect</option
                                ></select
                            >
                            <div class="form-text">
                                Applied to each task in this batch.
                            </div>
                        </div>
                        <div class="drop-zone text-center">
                            <div class="display-6 text-primary mb-2">＋</div>
                            <h2 class="h5">Choose audio files</h2>
                            <p class="muted">
                                Select one or more files from this computer.
                            </p>
                            <input
                                bind:this={fileInput}
                                class="form-control"
                                type="file"
                                accept="audio/*"
                                multiple
                                onchange={onFilesChange}
                                aria-label="Choose audio files"
                            />
                        </div>
                        {#if files.length}<div class="mt-4">
                                <div class="small fw-bold mb-2">
                                    Selected files · {files.length}
                                </div>
                                <ul class="list-group">
                                    {#each files as file, index (`${file.name}-${file.size}-${index}`)}<li
                                            class="list-group-item d-flex justify-content-between"
                                        >
                                            <span class="text-truncate me-3"
                                                >{file.name}</span
                                            ><span
                                                class="text-secondary small flex-shrink-0"
                                                >{formatSize(file.size)}</span
                                            >
                                        </li>{/each}
                                </ul>
                            </div>{/if}
                        <div class="d-flex justify-content-end mt-4">
                            <Button
                                color="primary"
                                disabled={!files.length || submitting}
                                onclick={submitBatch}
                                >{submitting
                                    ? "Submitting…"
                                    : `Submit ${files.length || ""} ${files.length === 1 ? "file" : "files"}`}</Button
                            >
                        </div>
                    </div>
                </div>
                <div class="col-lg-4">
                    <div class="surface p-4">
                        <div class="eyebrow mb-3">What happens next</div>
                        <div class="mb-3">
                            <div class="fw-semibold">
                                Files are submitted together
                            </div>
                            <div class="small muted">
                                Each file becomes a task in the new batch.
                            </div>
                        </div>
                        <div class="mb-3">
                            <div class="fw-semibold">Workers pick up tasks</div>
                            <div class="small muted">
                                The core schedules work to available workers.
                            </div>
                        </div>
                        <div>
                            <div class="fw-semibold">
                                Refresh for current status
                            </div>
                            <div class="small muted">
                                The core remains the source of truth for
                                progress.
                            </div>
                        </div>
                    </div>
                </div>
            </div>
        {/if}
    </main>
</div>
