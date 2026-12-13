import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CheckpointId,
  CheckpointScopeId,
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2Checkpoint,
  type OrchestrationV2CheckpointScope,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";

import * as CheckpointDiffQuery from "../checkpointing/CheckpointDiffQuery.ts";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as CheckpointCaptureService from "./CheckpointCaptureService.ts";
import * as CheckpointService from "./CheckpointService.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";

const readThreadEvents = (eventStore: EventStore.EventStoreV2["Service"], threadId: ThreadId) =>
  Stream.runCollect(eventStore.read({ threadId })).pipe(
    Effect.map((stored) => stored.map((entry) => entry.event)),
  );

// `git -C <cwd> -c <config> log ...` reads as `log`.
const gitSubcommand = (args: ReadonlyArray<string>) => {
  let index = 0;
  while (args[index] === "-C" || args[index] === "-c") index += 2;
  return args[index] ?? "";
};

const projectId = ProjectId.make("project:checkpoint-capture");
const providerInstanceId = ProviderInstanceId.make("codex");
const driver = ProviderDriverKind.make("codex");
const modelSelection = { instanceId: providerInstanceId, model: "gpt-5.4" } as const;

const stubAdapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
  instanceId: providerInstanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("CheckpointCaptureService.test does not open provider sessions"),
};

const makeWorkspaceFoldersLayer = (
  folders: Ref.Ref<ReadonlyArray<WorkspaceFolders.ThreadFolder>>,
) =>
  Layer.succeed(
    WorkspaceFolders.WorkspaceFolders,
    WorkspaceFolders.WorkspaceFolders.of({
      forThread: () =>
        Ref.get(folders).pipe(Effect.map((current) => ({ folders: current, extraRoots: [] }))),
      submodules: () => Effect.succeed([]),
      list: () => Effect.succeed({ folders: [] }),
      scan: () => Effect.die("CheckpointCaptureService.test: unexpected WorkspaceFolders.scan"),
    }),
  );

const makeCaptureHarness = (options?: {
  readonly folders?: Ref.Ref<ReadonlyArray<WorkspaceFolders.ThreadFolder>>;
  readonly gitCommands?: Array<ReadonlyArray<string>>;
  readonly wrapCheckpoints?: (
    service: CheckpointService.CheckpointServiceV2["Service"],
  ) => CheckpointService.CheckpointServiceV2["Service"];
}) => {
  const layerNode = NodeServices.layer;
  const layerDb = SqlitePersistence.layerMemory;
  const layerSettings = ServerSettings.layerTest();
  const layerVcsProcess = Layer.effect(
    VcsProcess.VcsProcess,
    Effect.map(VcsProcess.VcsProcess, (inner) =>
      VcsProcess.VcsProcess.of({
        run: (input) =>
          Effect.suspend(() => {
            options?.gitCommands?.push(input.args);
            return inner.run(input);
          }),
      }),
    ),
  ).pipe(Layer.provide(VcsProcess.layer), Layer.provide(layerNode));
  const layerCheckpointStore = CheckpointStore.layer.pipe(
    Layer.provide(VcsDriverRegistry.layer.pipe(Layer.provide(layerVcsProcess))),
    Layer.provide(layerNode),
  );
  const layerFolders =
    options?.folders !== undefined
      ? makeWorkspaceFoldersLayer(options.folders)
      : Layer.effect(
          WorkspaceFolders.WorkspaceFolders,
          Ref.make<ReadonlyArray<WorkspaceFolders.ThreadFolder>>([]).pipe(
            Effect.map((empty) =>
              WorkspaceFolders.WorkspaceFolders.of({
                forThread: () =>
                  Ref.get(empty).pipe(
                    Effect.map((current) => ({ folders: current, extraRoots: [] })),
                  ),
                submodules: () => Effect.succeed([]),
                list: () => Effect.succeed({ folders: [] }),
                scan: () =>
                  Effect.die("CheckpointCaptureService.test: unexpected WorkspaceFolders.scan"),
              }),
            ),
          ),
        );
  const baseCheckpoints = Layer.fresh(CheckpointService.layer).pipe(
    Layer.provide(Layer.mergeAll(IdAllocator.layer, layerCheckpointStore, layerFolders)),
    Layer.provide(layerNode),
  );
  const layerCheckpoints =
    options?.wrapCheckpoints === undefined
      ? baseCheckpoints
      : Layer.effect(
          CheckpointService.CheckpointServiceV2,
          Effect.map(CheckpointService.CheckpointServiceV2, options.wrapCheckpoints),
        ).pipe(Layer.provide(baseCheckpoints));
  const layerProjections = ProjectionStore.layer.pipe(Layer.provideMerge(layerDb));
  const layerEventStore = EventStore.layer.pipe(Layer.provide(layerDb));
  const layerEventSink = EventSink.layer.pipe(
    Layer.provide(Layer.mergeAll(layerEventStore, layerProjections, layerDb)),
  );
  const layerCore = ProviderReplayHarness.layerWithRegistry(
    { name: "checkpoint-capture" },
    ProviderAdapterRegistry.layerFromAdapters([stubAdapter]),
    { databaseLayer: layerDb, runEffectWorker: false },
  );
  const layerReceipts = CommandReceiptStore.layer.pipe(Layer.provide(layerDb));
  const layerMgmt = Layer.fresh(ThreadManagement.layer).pipe(
    Layer.provide(Layer.mergeAll(layerCore, layerReceipts, layerSettings)),
  );
  const layerDiffQuery = CheckpointDiffQuery.layer.pipe(
    Layer.provide(Layer.mergeAll(layerMgmt, layerCheckpointStore)),
    Layer.provide(layerNode),
  );
  const layerThreadCommands = ThreadCommandExecutor.layer;
  const layerCapture = Layer.fresh(CheckpointCaptureService.layer).pipe(
    Layer.provide(
      Layer.mergeAll(
        layerCheckpoints,
        layerEventSink,
        IdAllocator.layer,
        layerProjections,
        layerThreadCommands,
      ),
    ),
  );
  return Layer.mergeAll(
    layerDb,
    layerProjections,
    layerEventStore,
    layerVcsProcess,
    layerCheckpointStore,
    layerCheckpoints,
    layerCapture,
    layerDiffQuery,
    layerThreadCommands,
    IdAllocator.layer,
  ).pipe(Layer.provideMerge(Layer.mergeAll(NodeCrypto.layer, layerNode)));
};

const makeGitRepo = Effect.fnUntraced(function* (prefix: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const vcsProcess = yield* VcsProcess.VcsProcess;
  const cwd = yield* fileSystem.makeTempDirectoryScoped({ prefix });
  const git = (target: string, ...args: ReadonlyArray<string>) =>
    vcsProcess.run({ operation: "test.git", command: "git", cwd: target, args }).pipe(
      Effect.map((result) => result.stdout.trim()),
      Effect.orDie,
    );
  const write = (file: string, contents: string) =>
    fileSystem
      .makeDirectory(path.dirname(file), { recursive: true })
      .pipe(Effect.andThen(fileSystem.writeFileString(file, contents)), Effect.orDie);
  const initRepository = (target: string) =>
    Effect.gen(function* () {
      yield* write(path.join(target, "README.md"), "# start\n");
      yield* git(target, "init");
      yield* git(target, "config", "user.email", "test@test.com");
      yield* git(target, "config", "user.name", "Test");
      yield* git(target, "add", ".");
      yield* git(target, "commit", "-m", "initial commit");
    });
  return { cwd, git, write, initRepository };
});

interface SeedThreadInput {
  readonly name: string;
  readonly cwd: string;
  readonly now: DateTime.Utc;
  readonly ordinal?: number;
  readonly runStatus?: "waiting" | "completed" | "interrupted" | "cancelled";
  readonly completedAt?: DateTime.Utc | null;
  readonly delegatedCompletion?: OrchestrationV2Run["delegatedCompletion"];
  readonly sideChat?: boolean;
  readonly withBaseline?: boolean;
}

const seedThread = Effect.fnUntraced(function* (input: SeedThreadInput) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const checkpoints = yield* CheckpointService.CheckpointServiceV2;
  const ordinal = input.ordinal ?? 1;
  const status = input.runStatus ?? "waiting";
  const completedAt = input.completedAt === undefined ? null : input.completedAt;
  const threadId = ThreadId.make(`thread:${input.name}`);
  const runId = RunId.make(`run:${input.name}:${ordinal}`);
  const rootNodeId = NodeId.make(`node:${input.name}:${ordinal}`);
  const scopeId = CheckpointScopeId.make(`scope:${input.name}`);
  const providerThreadId = ProviderThreadId.make(`provider-thread:${input.name}`);
  const run: OrchestrationV2Run = {
    id: runId,
    threadId,
    ordinal,
    providerInstanceId,
    modelSelection,
    providerThreadId,
    userMessageId: MessageId.make(`message:${input.name}:${ordinal}`),
    rootNodeId,
    activeAttemptId: null,
    status,
    requestedAt: input.now,
    startedAt: input.now,
    completedAt,
    checkpointId: null,
    contextHandoffId: null,
    ...(input.delegatedCompletion === undefined
      ? {}
      : { delegatedCompletion: input.delegatedCompletion }),
  };
  const rootNode = {
    id: rootNodeId,
    threadId,
    runId,
    parentNodeId: null,
    rootNodeId,
    kind: "root_turn" as const,
    status,
    countsForRun: true,
    providerThreadId,
    providerTurnId: null,
    nativeItemRef: null,
    runtimeRequestId: null,
    checkpointScopeId: scopeId,
    startedAt: input.now,
    completedAt,
  };
  const scope: OrchestrationV2CheckpointScope = {
    id: scopeId,
    threadId,
    runId,
    nodeId: rootNodeId,
    parentScopeId: null,
    providerThreadId,
    kind: "root_run",
    ordinalWithinParent: 0,
    advancesAppRunCount: true,
    cwd: input.cwd,
    createdAt: input.now,
  };
  const baseEvents: Array<OrchestrationV2DomainEvent> = [
    {
      id: EventId.make(`event:${input.name}:thread`),
      type: "thread.created",
      threadId,
      occurredAt: input.now,
      payload: {
        createdBy: "user",
        creationSource: "web",
        id: threadId,
        projectId,
        title: input.name,
        providerInstanceId,
        modelSelection,
        runtimeMode: input.sideChat ? "approval-required" : "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: input.sideChat ? input.cwd : null,
        activeProviderThreadId: null,
        lineage: input.sideChat
          ? {
              parentThreadId: ThreadId.make("thread:parent"),
              relationshipToParent: "fork",
              rootThreadId: ThreadId.make("thread:parent"),
              sideChat: true,
            }
          : { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
        forkedFrom: null,
        createdAt: input.now,
        updatedAt: input.now,
        archivedAt: null,
        settledOverride: null,
        settledAt: null,
        lastVisitedAt: null,
        deletedAt: null,
      },
    },
    {
      id: EventId.make(`event:${input.name}:run`),
      type: "run.updated",
      threadId,
      runId,
      nodeId: rootNodeId,
      providerInstanceId,
      occurredAt: input.now,
      payload: run,
    },
    {
      id: EventId.make(`event:${input.name}:node`),
      type: "node.updated",
      threadId,
      runId,
      nodeId: rootNodeId,
      providerInstanceId,
      occurredAt: input.now,
      payload: rootNode,
    },
    {
      id: EventId.make(`event:${input.name}:provider-thread`),
      type: "provider-thread.updated",
      threadId,
      nodeId: rootNodeId,
      driver,
      providerInstanceId,
      occurredAt: input.now,
      payload: {
        id: providerThreadId,
        driver,
        providerInstanceId,
        providerSessionId: null,
        appThreadId: threadId,
        ownerNodeId: rootNodeId,
        nativeThreadRef: null,
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: 1,
        lastRunOrdinal: ordinal,
        handoffIds: [],
        forkedFrom: null,
        createdAt: input.now,
        updatedAt: input.now,
      },
    },
    {
      id: EventId.make(`event:${input.name}:scope`),
      type: "checkpoint-scope.created",
      threadId,
      runId,
      nodeId: rootNodeId,
      occurredAt: input.now,
      payload: scope,
    },
  ];
  let baseline: OrchestrationV2Checkpoint | undefined;
  if (input.withBaseline) {
    yield* checkpoints.captureBaseline({ scope, ordinalWithinScope: 0 });
    const ref = yield* CheckpointService.checkpointRefForScopeOrdinal({
      scopeId,
      ordinalWithinScope: 0,
    });
    baseline = {
      id: CheckpointId.make(`checkpoint:${input.name}:baseline-0`),
      threadId,
      scopeId,
      runId: null,
      nodeId: rootNodeId,
      parentCheckpointId: null,
      ordinalWithinScope: 0,
      appRunOrdinal: null,
      ref,
      status: "ready",
      files: [],
      capturedAt: input.now,
    };
    baseEvents.push({
      id: EventId.make(`event:${input.name}:baseline`),
      type: "checkpoint.captured",
      threadId,
      nodeId: rootNodeId,
      driver,
      providerInstanceId,
      occurredAt: input.now,
      payload: baseline,
    });
  }
  yield* Effect.forEach(baseEvents, (event) => projections.apply(event), { discard: true });
  return { threadId, runId, rootNodeId, scopeId, providerThreadId, run, rootNode, scope, baseline };
});

it.effect("captures without decoding history or losing newer delegated completion", () =>
  Effect.gen(function* () {
    const repo = yield* makeGitRepo("capture-delegated-");
    yield* repo.initRepository(repo.cwd);
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const eventStore = yield* EventStore.EventStoreV2;
    const service = yield* CheckpointCaptureService.CheckpointCaptureServiceV2;
    const sql = yield* SqlClient.SqlClient;
    const now = yield* DateTime.now;
    const later = DateTime.add(now, { seconds: 1 });
    const ordinal = 128;
    const taskId = NodeId.make("node:checkpoint-capture-task");
    const deliveryMessageId = MessageId.make("message:checkpoint-capture-delivery");
    const staleDelegatedCompletion = {
      disposition: "open" as const,
      nextGeneration: 1,
      delivery: null,
    };
    const newerCohort = {
      disposition: "open" as const,
      nextGeneration: 2,
      delivery: { generation: 1, messageId: deliveryMessageId, taskIds: [taskId] },
    };

    const seeded = yield* seedThread({
      name: "delegated",
      cwd: repo.cwd,
      now,
      ordinal,
      runStatus: "completed",
      completedAt: now,
      delegatedCompletion: staleDelegatedCompletion,
      withBaseline: true,
    });
    yield* sql`WITH RECURSIVE history(ordinal) AS (
      SELECT 1 UNION ALL SELECT ordinal + 1 FROM history WHERE ordinal < ${ordinal - 1}
    )
    INSERT INTO orchestration_v2_projection_checkpoints
      (checkpoint_id, thread_id, scope_id, node_id, ordinal_within_scope, status,
        captured_at, payload_json)
    SELECT 'checkpoint:history:' || ordinal, ${seeded.threadId}, ${seeded.scopeId}, ${seeded.rootNodeId},
      ordinal, 'ready', ${DateTime.formatIso(now)}, '{}' FROM history`;
    const baselineContext = yield* projections.getCheckpointCaptureContext(
      seeded.threadId,
      { runId: seeded.runId, scopeId: seeded.scopeId },
      { preservedCheckpoints: "baselines" },
    );
    assert.deepEqual(
      [...baselineContext.preservedCheckpointOrdinals].toSorted((a, b) => a - b),
      [0, ordinal - 1],
    );
    yield* sql`INSERT OR REPLACE INTO orchestration_v2_projection_turn_items
      (turn_item_id, thread_id, run_id, node_id, provider_thread_id, provider_turn_id,
        parent_item_id, ordinal, type, status, updated_at, payload_json)
      VALUES ('obsolete-history', ${seeded.threadId}, ${seeded.runId}, ${seeded.rootNodeId}, NULL, NULL,
        NULL, 1, 'assistant_message', 'completed', ${DateTime.formatIso(now)}, '{"obsolete":true}')`;
    yield* sql`UPDATE orchestration_v2_projection_checkpoints
      SET payload_json = json_set(payload_json, '$.files', 'obsolete file summary')
      WHERE checkpoint_id = ${seeded.baseline!.id}`;
    assert.equal(
      (yield* Effect.exit(projections.getThreadProjection(seeded.threadId)))._tag,
      "Failure",
    );

    const incomplete = yield* service
      .execute({
        threadId: seeded.threadId,
        runId: seeded.runId,
        scopeId: CheckpointScopeId.make("missing-scope"),
      })
      .pipe(Effect.flip);
    assert.instanceOf(incomplete, CheckpointCaptureService.CheckpointCaptureExecutionError);

    // Concurrent newer cohort arrives before capture finishes committing.
    yield* projections.apply({
      id: EventId.make("event:delegated:newer-cohort"),
      type: "run.updated",
      threadId: seeded.threadId,
      runId: seeded.runId,
      nodeId: seeded.rootNodeId,
      providerInstanceId,
      occurredAt: later,
      payload: { ...seeded.run, delegatedCompletion: newerCohort },
    });

    yield* service.execute({
      threadId: seeded.threadId,
      runId: seeded.runId,
      scopeId: seeded.scopeId,
    });
    const eventsAfterFirst = yield* readThreadEvents(eventStore, seeded.threadId);
    const runUpdated = eventsAfterFirst.find((event) => event.type === "run.updated");
    assert.isDefined(runUpdated);
    if (runUpdated?.type === "run.updated") {
      assert.equal(runUpdated.payload.status, "completed");
      assert.deepEqual(runUpdated.payload.completedAt, now);
      assert.isUndefined(
        runUpdated.payload.delegatedCompletion,
        "checkpoint capture must omit delegatedCompletion so ProjectionStore keeps a newer cohort",
      );
    }
    assert.isFalse(eventsAfterFirst.some((event) => event.type === "node.updated"));

    const projectedRun = (yield* projections.getCheckpointCaptureContext(seeded.threadId, {
      runId: seeded.runId,
      scopeId: seeded.scopeId,
    })).run;
    assert.equal(projectedRun?.status, "completed");
    assert.isNotNull(projectedRun?.checkpointId);
    assert.deepEqual(projectedRun?.delegatedCompletion, newerCohort);

    // At-least-once retry commits nothing more.
    yield* service.execute({
      threadId: seeded.threadId,
      runId: seeded.runId,
      scopeId: seeded.scopeId,
    });
    assert.equal(
      (yield* readThreadEvents(eventStore, seeded.threadId)).length,
      eventsAfterFirst.length,
    );
  }).pipe(Effect.scoped, Effect.provide(makeCaptureHarness())),
);

// Stop can be accepted while the provider's successful terminal is being written: the run is
// then `waiting` with a stored request and no result, and capture is what settles it.
it.effect("ends a waiting run as interrupted when Stop was accepted before capture", () =>
  Effect.gen(function* () {
    const repo = yield* makeGitRepo("capture-stop-race-");
    yield* repo.initRepository(repo.cwd);
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const eventStore = yield* EventStore.EventStoreV2;
    const ids = yield* IdAllocator.IdAllocatorV2;
    const service = yield* CheckpointCaptureService.CheckpointCaptureServiceV2;
    const now = yield* DateTime.now;
    const seeded = yield* seedThread({
      name: "stop-race",
      cwd: repo.cwd,
      now,
      runStatus: "waiting",
      withBaseline: true,
    });
    yield* projections.apply({
      id: EventId.make("event:stop-race:interrupt-request"),
      type: "turn-item.updated",
      threadId: seeded.threadId,
      runId: seeded.runId,
      nodeId: seeded.rootNodeId,
      providerInstanceId,
      occurredAt: now,
      payload: {
        id: ids.derive.runSignalTurnItem({ runId: seeded.runId, signal: "interrupt-request" }),
        threadId: seeded.threadId,
        runId: seeded.runId,
        nodeId: seeded.rootNodeId,
        providerThreadId: seeded.providerThreadId,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "completed",
        title: "Interrupt requested",
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        type: "run_interrupt_request",
        message: "Stopped by user",
      },
    });

    yield* service.execute({
      threadId: seeded.threadId,
      runId: seeded.runId,
      scopeId: seeded.scopeId,
    });

    const events = yield* readThreadEvents(eventStore, seeded.threadId);
    const runUpdated = events.find((event) => event.type === "run.updated");
    assert.equal(
      runUpdated?.type === "run.updated" ? runUpdated.payload.status : undefined,
      "interrupted",
    );
    assert.isTrue(
      events.some(
        (event) =>
          event.type === "turn-item.updated" && event.payload.type === "run_interrupt_result",
      ),
      "the accepted Stop request must be paired with a result",
    );
  }).pipe(Effect.scoped, Effect.provide(makeCaptureHarness())),
);

// A stopped run is captured after it ends; by then the next root run, dispatched or queued, may
// have re-created the thread's one root scope with its own node and time.
it.effect("attributes the baselines a late capture materializes to the stopped run", () =>
  Effect.gen(function* () {
    const repo = yield* makeGitRepo("capture-late-");
    yield* repo.initRepository(repo.cwd);
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const eventStore = yield* EventStore.EventStoreV2;
    const service = yield* CheckpointCaptureService.CheckpointCaptureServiceV2;
    const requestedAt = yield* DateTime.now;
    const stoppedAt = DateTime.add(requestedAt, { seconds: 1 });
    const rescopedAt = DateTime.add(requestedAt, { seconds: 2 });
    const seeded = yield* seedThread({
      name: "late-2",
      cwd: repo.cwd,
      now: requestedAt,
      ordinal: 2,
      runStatus: "interrupted",
      completedAt: stoppedAt,
    });
    const nextRunId = RunId.make("run:late-2-next");
    const nextRootNodeId = NodeId.make("node:late-2-next-root");
    yield* projections.apply({
      id: EventId.make("event:late-2:scope-of-next-run"),
      type: "checkpoint-scope.created",
      threadId: seeded.threadId,
      runId: nextRunId,
      nodeId: nextRootNodeId,
      occurredAt: rescopedAt,
      payload: { ...seeded.scope, runId: nextRunId, nodeId: nextRootNodeId, createdAt: rescopedAt },
    });

    yield* service.execute({
      threadId: seeded.threadId,
      runId: seeded.runId,
      scopeId: seeded.scopeId,
    });

    const baselines = (yield* readThreadEvents(eventStore, seeded.threadId)).flatMap((event) =>
      event.type === "checkpoint.captured" && event.payload.runId === null ? [event] : [],
    );
    assert.deepEqual(
      baselines.map((event) => event.payload.ordinalWithinScope),
      [0, 1],
    );
    for (const baseline of baselines) {
      assert.equal(baseline.nodeId, seeded.rootNodeId);
      assert.equal(baseline.payload.nodeId, seeded.rootNodeId);
      assert.deepEqual(baseline.payload.capturedAt, requestedAt);
    }
  }).pipe(Effect.scoped, Effect.provide(makeCaptureHarness())),
);

it.effect("records the checkpoint and keeps a run cancelled when cancelled during capture", () =>
  Effect.gen(function* () {
    const onCapture = yield* Ref.make<Effect.Effect<void>>(Effect.void);
    const layer = makeCaptureHarness({
      wrapCheckpoints: (inner) => ({
        ...inner,
        capture: (input) =>
          Ref.get(onCapture).pipe(Effect.flatten, Effect.andThen(inner.capture(input))),
      }),
    });
    yield* Effect.gen(function* () {
      const repo = yield* makeGitRepo("capture-cancelled-");
      yield* repo.initRepository(repo.cwd);
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const eventStore = yield* EventStore.EventStoreV2;
      const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
      const service = yield* CheckpointCaptureService.CheckpointCaptureServiceV2;
      const now = yield* DateTime.now;
      const cancelledAt = DateTime.add(now, { seconds: 1 });
      const seeded = yield* seedThread({
        name: "cancelled",
        cwd: repo.cwd,
        now,
        runStatus: "waiting",
        withBaseline: true,
      });
      yield* Ref.set(
        onCapture,
        Effect.gen(function* () {
          yield* projections.apply({
            id: EventId.make("event:cancelled:run-cancelled"),
            type: "run.updated",
            threadId: seeded.threadId,
            runId: seeded.runId,
            nodeId: seeded.rootNodeId,
            providerInstanceId,
            occurredAt: cancelledAt,
            payload: { ...seeded.run, status: "cancelled", completedAt: cancelledAt },
          });
          yield* projections.apply({
            id: EventId.make("event:cancelled:node-cancelled"),
            type: "node.updated",
            threadId: seeded.threadId,
            runId: seeded.runId,
            nodeId: seeded.rootNodeId,
            providerInstanceId,
            occurredAt: cancelledAt,
            payload: { ...seeded.rootNode, status: "cancelled", completedAt: cancelledAt },
          });
        }).pipe((effect) => threadCommands.withLock(seeded.threadId, effect), Effect.orDie),
      );

      yield* service.execute({
        threadId: seeded.threadId,
        runId: seeded.runId,
        scopeId: seeded.scopeId,
      });
      const eventsAfterFirst = yield* readThreadEvents(eventStore, seeded.threadId);
      yield* service.execute({
        threadId: seeded.threadId,
        runId: seeded.runId,
        scopeId: seeded.scopeId,
      });
      assert.equal(
        (yield* readThreadEvents(eventStore, seeded.threadId)).length,
        eventsAfterFirst.length,
      );

      const projected = yield* projections.getCheckpointCaptureContext(seeded.threadId, {
        runId: seeded.runId,
        scopeId: seeded.scopeId,
      });
      assert.equal(projected.run?.status, "cancelled");
      assert.isNotNull(projected.run?.checkpointId);
      assert.equal(
        projected.run?.completedAt ? DateTime.formatIso(projected.run.completedAt) : null,
        DateTime.formatIso(cancelledAt),
      );
      assert.equal(projected.rootNode?.status, "cancelled");
      assert.deepEqual([...projected.preservedCheckpointOrdinals].toSorted(), [0, 1]);

      const { checkpoints } = yield* projections.getThreadRecords(seeded.threadId, ["checkpoints"]);
      const captured = checkpoints.find(
        (candidate) => candidate.id === projected.run?.checkpointId,
      )!;
      // A rewind leaves the run's checkpoint stale; the next capture must rebaseline it.
      yield* projections.apply({
        id: EventId.make("event:cancelled:captured-stale"),
        type: "checkpoint.captured",
        threadId: seeded.threadId,
        runId: seeded.runId,
        nodeId: seeded.rootNodeId,
        providerInstanceId,
        occurredAt: cancelledAt,
        payload: { ...captured, status: "stale" },
      });
      assert.deepEqual(
        (yield* projections.getCheckpointCaptureContext(seeded.threadId, {
          runId: seeded.runId,
          scopeId: seeded.scopeId,
        })).preservedCheckpointOrdinals,
        [0],
      );

      // A failed capture still records which run ended there; the next capture must keep that link.
      yield* projections.apply({
        id: EventId.make("event:cancelled:captured-error"),
        type: "checkpoint.captured",
        threadId: seeded.threadId,
        runId: seeded.runId,
        nodeId: seeded.rootNodeId,
        providerInstanceId,
        occurredAt: cancelledAt,
        payload: { ...captured, status: "error" },
      });
      assert.deepEqual(
        [
          ...(yield* projections.getCheckpointCaptureContext(seeded.threadId, {
            runId: seeded.runId,
            scopeId: seeded.scopeId,
          })).preservedCheckpointOrdinals,
        ].toSorted(),
        [0, 1],
      );
    }).pipe(Effect.scoped, Effect.provide(layer));
  }),
);

// A thread on real Git checkouts: `folders` is what the project tracks, read at each turn.
const withTrackedRepositories = <A, E, R>(
  name: string,
  use: (context: {
    readonly root: string;
    readonly folders: Ref.Ref<ReadonlyArray<WorkspaceFolders.ThreadFolder>>;
    readonly git: (cwd: string, ...args: ReadonlyArray<string>) => Effect.Effect<string>;
    readonly initRepository: (cwd: string) => Effect.Effect<void>;
    readonly write: (file: string, contents: string) => Effect.Effect<void>;
    /** Runs one turn: baseline, the turn's edits, then the capture. Returns what it committed. */
    readonly turn: (
      ordinal: number,
      edits: Effect.Effect<void>,
    ) => Effect.Effect<
      ReadonlyArray<{
        readonly type: string;
        readonly label: string;
        readonly ordinal?: number;
        readonly run?: boolean;
        readonly status?: string;
        readonly files?: ReadonlyArray<string>;
      }>
    >;
    readonly capture: (ordinal: number) => Effect.Effect<void>;
    readonly threadId: ThreadId;
    readonly ids: IdAllocator.IdAllocatorV2["Service"];
    readonly diffs: CheckpointDiffQuery.CheckpointDiffQuery["Service"];
    readonly eventStore: EventStore.EventStoreV2["Service"];
    readonly projections: ProjectionStore.ProjectionStoreV2["Service"];
    readonly captureService: CheckpointCaptureService.CheckpointCaptureServiceV2["Service"];
    /** The git commands run since the last call, each as its subcommand and arguments. */
    readonly takeGitCommands: Effect.Effect<ReadonlyArray<ReadonlyArray<string>>>;
  }) => Effect.Effect<A, E, R>,
) =>
  Effect.gen(function* () {
    const folders = yield* Ref.make<ReadonlyArray<WorkspaceFolders.ThreadFolder>>([]);
    const gitCommands: Array<ReadonlyArray<string>> = [];
    const layer = makeCaptureHarness({ folders, gitCommands });
    return yield* Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const eventStore = yield* EventStore.EventStoreV2;
      const checkpoints = yield* CheckpointService.CheckpointServiceV2;
      const captureService = yield* CheckpointCaptureService.CheckpointCaptureServiceV2;
      const now = yield* DateTime.now;
      const repo = yield* makeGitRepo(`${name}-`);
      const seeded = yield* seedThread({ name, cwd: repo.cwd, now, runStatus: "waiting" });
      const {
        threadId: repositoryThreadId,
        scopeId: repositoryRootScopeId,
        providerThreadId: repositoryProviderThreadId,
        scope: rootScope,
      } = seeded;
      const labels = new Map<string, string>([[repositoryRootScopeId, "root"]]);
      const event = { threadId: repositoryThreadId, providerInstanceId, occurredAt: now };

      const seedRun = (ordinal: number) =>
        Effect.forEach(
          [
            {
              ...event,
              id: EventId.make(`event:${name}:run:${ordinal}`),
              type: "run.updated",
              runId: RunId.make(`run:${name}:${ordinal}`),
              payload: {
                id: RunId.make(`run:${name}:${ordinal}`),
                threadId: repositoryThreadId,
                ordinal,
                providerInstanceId,
                modelSelection,
                providerThreadId: repositoryProviderThreadId,
                userMessageId: MessageId.make(`message:${name}:${ordinal}`),
                rootNodeId: NodeId.make(`node:${name}:${ordinal}`),
                activeAttemptId: null,
                status: "waiting",
                requestedAt: now,
                startedAt: now,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
            {
              ...event,
              id: EventId.make(`event:${name}:node:${ordinal}`),
              type: "node.updated",
              runId: RunId.make(`run:${name}:${ordinal}`),
              payload: {
                id: NodeId.make(`node:${name}:${ordinal}`),
                threadId: repositoryThreadId,
                runId: RunId.make(`run:${name}:${ordinal}`),
                parentNodeId: null,
                rootNodeId: NodeId.make(`node:${name}:${ordinal}`),
                kind: "root_turn",
                status: "waiting",
                countsForRun: true,
                providerThreadId: repositoryProviderThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                runtimeRequestId: null,
                checkpointScopeId: repositoryRootScopeId,
                startedAt: now,
                completedAt: null,
              },
            },
          ] satisfies ReadonlyArray<OrchestrationV2DomainEvent>,
          (seed) => projections.apply(seed),
          { discard: true },
        );
      const captureRun = (ordinal: number) =>
        captureService
          .execute({
            threadId: repositoryThreadId,
            runId: RunId.make(`run:${name}:${ordinal}`),
            scopeId: repositoryRootScopeId,
          })
          .pipe(Effect.orDie);
      const turn = (ordinal: number, edits: Effect.Effect<void>) =>
        Effect.gen(function* () {
          yield* seedRun(ordinal);
          yield* checkpoints.captureBaseline({
            scope: rootScope,
            ordinalWithinScope: ordinal - 1,
            thread: { projectId, worktreePath: null },
          });
          yield* edits;
          const beforeCount = (yield* readThreadEvents(eventStore, repositoryThreadId)).length;
          yield* captureRun(ordinal);
          const committed = (yield* readThreadEvents(eventStore, repositoryThreadId)).slice(
            beforeCount,
          );
          return committed.flatMap((recorded) => {
            if (recorded.type === "checkpoint-scope.created") {
              labels.set(recorded.payload.id, recorded.payload.label ?? "unlabelled");
              return [{ type: "scope", label: recorded.payload.label ?? "unlabelled" }];
            }
            if (recorded.type !== "checkpoint.captured") return [];
            return [
              {
                type: "checkpoint",
                label: labels.get(recorded.payload.scopeId) ?? "unknown",
                ordinal: recorded.payload.ordinalWithinScope,
                run: recorded.payload.runId !== null,
                status: recorded.payload.status,
                files: recorded.payload.files.map((file) => file.path),
              },
            ];
          });
        }).pipe(Effect.orDie);

      return yield* use({
        root: repo.cwd,
        folders,
        git: repo.git,
        initRepository: repo.initRepository,
        write: repo.write,
        turn,
        capture: captureRun,
        threadId: repositoryThreadId,
        ids: yield* IdAllocator.IdAllocatorV2,
        diffs: yield* CheckpointDiffQuery.CheckpointDiffQuery,
        eventStore,
        projections,
        captureService,
        takeGitCommands: Effect.sync(() => {
          const taken = gitCommands.slice();
          gitCommands.length = 0;
          return taken;
        }),
      });
    }).pipe(Effect.provide(layer), Effect.scoped);
  });

it.effect("completes a side chat run with a missing checkpoint and never touches git", () =>
  withTrackedRepositories("capture-side-chat", (thread) =>
    Effect.gen(function* () {
      yield* thread.initRepository(thread.root);
      yield* thread.takeGitCommands;
      const now = yield* DateTime.now;
      const seeded = yield* seedThread({
        name: "side-chat",
        cwd: thread.root,
        now,
        runStatus: "waiting",
        sideChat: true,
      });
      yield* thread.captureService.execute({
        threadId: seeded.threadId,
        runId: seeded.runId,
        scopeId: seeded.scopeId,
      });
      assert.deepEqual(yield* thread.takeGitCommands, []);
      const { checkpoints, runs } = yield* thread.projections.getThreadRecords(seeded.threadId, [
        "runs",
        "checkpoints",
      ]);
      assert.equal(runs[0]?.status, "completed");
      const checkpoint = checkpoints.find((candidate) => candidate.id === runs[0]?.checkpointId);
      assert.equal(checkpoint?.status, "missing");
    }),
  ),
);

it.effect("captures a turn without re-reading the previous checkpoint", () =>
  withTrackedRepositories("capture-git-commands", (thread) =>
    Effect.gen(function* () {
      const { root } = thread;
      yield* thread.initRepository(root);
      yield* thread.turn(1, thread.write(`${root}/README.md`, "# one\n"));
      // Counted from after the turn's edits, so only the capture itself.
      const capture = (ordinal: number, edits: Effect.Effect<void>) =>
        Effect.gen(function* () {
          const recorded = yield* thread.turn(
            ordinal,
            edits.pipe(Effect.andThen(thread.takeGitCommands)),
          );
          return {
            files: recorded.flatMap((entry) => entry.files ?? []),
            commands: (yield* thread.takeGitCommands).map(gitSubcommand),
          };
        });
      // Turn 1 kept the scope's index, so no read-tree or ls-files rebuilds it. diff-tree
      // lists where it differs from HEAD, cat-file checks its blobs survived gc, and the
      // second diff-tree checks no .gitattributes changed under it.
      const snapshot = [
        "rev-parse",
        "log",
        "config",
        "diff-tree",
        "cat-file",
        "add",
        "write-tree",
        "diff-tree",
        "log",
        "commit-tree",
        "update-ref",
      ];

      assert.deepEqual(yield* capture(2, thread.write(`${root}/README.md`, "# two\n")), {
        files: ["README.md"],
        commands: [...snapshot, "diff"],
      });
      // Nothing changed, so there is nothing to diff.
      assert.deepEqual(yield* capture(3, Effect.void), { files: [], commands: snapshot });
      // A commit moves HEAD; its paths are read without resolving the range again.
      const committed = yield* capture(
        4,
        thread
          .write(`${root}/README.md`, "# four\n")
          .pipe(Effect.andThen(thread.git(root, "commit", "-am", "four")), Effect.asVoid),
      );
      assert.deepEqual(committed.files, ["README.md"]);
      // The summary's reads run side by side, so only which commands ran is fixed.
      assert.deepEqual(
        committed.commands.toSorted(),
        [
          ...snapshot,
          "diff",
          "version",
          "rev-list",
          "diff",
          "diff",
          "log",
          "log",
          "log",
        ].toSorted(),
      );
    }),
  ),
);

it.effect("checkpoints the repositories a folder that is not a repository holds", () =>
  withTrackedRepositories("capture-wrapper", (thread) =>
    Effect.gen(function* () {
      const { root } = thread;
      const repository = (name: string) => ({
        name,
        path: `${root}/${name}`,
        isGitRepository: true,
      });
      yield* Effect.forEach(["api", "web", "docs"], (name) =>
        thread.initRepository(`${root}/${name}`),
      );
      yield* thread.write(`${root}/notes/todo.md`, "plain folder\n");
      yield* Ref.set(thread.folders, [
        repository("api"),
        repository("web"),
        { name: "notes", path: `${root}/notes`, isGitRepository: false },
      ]);
      const ready = (label: string, ordinal: number, files?: ReadonlyArray<string>) => ({
        type: "checkpoint",
        label,
        ordinal,
        run: files !== undefined,
        status: "ready",
        files: files ?? [],
      });
      const missingRoot = (ordinal: number, run: boolean) => ({
        ...ready("root", ordinal, run ? [] : undefined),
        status: "missing",
      });

      // Only the repository the turn changed is recorded; `web` and the plain folder are not.
      assert.deepEqual(yield* thread.turn(1, thread.write(`${root}/api/README.md`, "# first\n")), [
        { type: "scope", label: "api" },
        ready("api", 0),
        ready("api", 1, ["README.md"]),
        missingRoot(0, false),
        missingRoot(1, true),
      ]);
      // An at-least-once retry of a settled run commits nothing more.
      const eventsAfterTurn1 = (yield* readThreadEvents(thread.eventStore, thread.threadId)).length;
      yield* thread.capture(1);
      assert.strictEqual(
        (yield* readThreadEvents(thread.eventStore, thread.threadId)).length,
        eventsAfterTurn1,
      );

      // `docs` joins the project mid-thread and starts from this turn's baseline. `api` keeps
      // the scope it had, and the checkpoint its first turn recorded is this turn's baseline.
      yield* Ref.update(thread.folders, (current) => [...current, repository("docs")]);
      assert.deepEqual(
        yield* thread.turn(
          2,
          // The agent commits its work in `api` and leaves `docs` uncommitted.
          Effect.gen(function* () {
            yield* thread.write(`${root}/api/src/main.ts`, "export {};\n");
            yield* thread.git(`${root}/api`, "add", ".");
            yield* thread.git(`${root}/api`, "commit", "-m", "the turn's own commit");
            yield* thread.write(`${root}/docs/README.md`, "# docs\n");
          }),
        ),
        [
          ready("api", 2, ["src/main.ts"]),
          { type: "scope", label: "docs" },
          ready("docs", 1),
          ready("docs", 2, ["README.md"]),
          missingRoot(0, false),
          missingRoot(2, true),
        ],
      );
      const context = yield* thread.projections.getCheckpointContext(thread.threadId);
      assert.sameMembers(
        context.checkpointScopes.flatMap((scope) =>
          typeof scope.repositoryPath === "string" ? [scope.id] : [],
        ),
        yield* Effect.forEach(["api", "docs"], (name) =>
          thread.ids.allocate.checkpointScope({
            threadId: thread.threadId,
            name: `repository:${root}/${name}`,
          }),
        ),
      );

      const lastTurn = yield* thread.diffs.getTurnDiff({
        threadId: thread.threadId,
        fromTurnCount: 1,
        toTurnCount: 2,
      });
      assert.strictEqual(lastTurn.diff, "");
      assert.deepEqual(
        lastTurn.repositories?.map(({ diff: _diff, ...repository }) => repository),
        ["api", "docs"].map((name) => ({
          name,
          repositoryPath: `${root}/${name}`,
          relativePath: name,
        })),
      );
      assert.include(lastTurn.repositories?.[0]?.diff, "b/src/main.ts");
      assert.notInclude(lastTurn.repositories?.[0]?.diff, "README.md");
      // The whole thread: both of `api`'s turns, and `docs` from the turn it joined.
      const wholeThread = yield* thread.diffs.getFullThreadDiff({
        threadId: thread.threadId,
        toTurnCount: 2,
      });
      assert.deepEqual(
        wholeThread.repositories?.map((repository) => repository.name),
        ["api", "docs"],
      );
      assert.include(wholeThread.repositories?.[0]?.diff, "b/README.md");
      assert.include(wholeThread.repositories?.[0]?.diff, "b/src/main.ts");
    }),
  ),
);

it.effect("keeps a clone inside a Git project folder out of that folder's checkpoint", () =>
  withTrackedRepositories("capture-nested", (thread) =>
    Effect.gen(function* () {
      const { root } = thread;
      const clone = `${root}/vendor/lib`;
      yield* thread.initRepository(root);
      yield* thread.initRepository(clone);
      yield* Ref.set(thread.folders, [{ name: "lib", path: clone, isGitRepository: true }]);

      const recorded = yield* thread.turn(
        1,
        Effect.all([
          thread.write(`${root}/README.md`, "# project\n"),
          thread.write(`${clone}/README.md`, "# clone\n"),
        ]),
      );

      // The project folder lists its own file, not the clone as a gitlink or an untracked tree.
      assert.deepEqual(
        recorded.flatMap((entry) =>
          entry.run === true ? [{ label: entry.label, files: entry.files }] : [],
        ),
        [
          { label: "lib", files: ["README.md"] },
          { label: "root", files: ["README.md"] },
        ],
      );
      const turnDiff = yield* thread.diffs.getTurnDiff({
        threadId: thread.threadId,
        fromTurnCount: 0,
        toTurnCount: 1,
      });
      assert.notInclude(turnDiff.diff, "vendor/lib");
      assert.deepEqual(
        turnDiff.repositories?.map((repository) => repository.relativePath),
        ["vendor/lib"],
      );
    }),
  ),
);
