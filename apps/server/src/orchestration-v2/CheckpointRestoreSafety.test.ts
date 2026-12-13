import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CheckpointId,
  CheckpointScopeId,
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2CheckpointScope,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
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
import * as Stream from "effect/Stream";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerConfig from "../config.ts";
import * as GitWorkflowService from "../git/GitWorkflowService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as TaskFolderStore from "../workspace/TaskFolderStore.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import { isCheckpointRestoreIsolated } from "./CheckpointRestoreSafety.ts";
import * as CheckpointRollbackService from "./CheckpointRollbackService.ts";
import * as CheckpointService from "./CheckpointService.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import { layerNoTaskFolders } from "./ProviderTurnStartService.testkit.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";

const driver = ProviderDriverKind.make("codex");
const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "gpt-5.4" } as const;

const makeRollbackAdapter = (
  onRollback?: () => void,
): ProviderAdapter.ProviderAdapterV2["Service"] => {
  const unsupported = (method: string) =>
    Effect.die(`CheckpointRestoreSafety.test: unexpected ${method}`);
  return {
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (session) =>
      Effect.map(DateTime.now, (now) => ({
        instanceId,
        driver,
        providerSessionId: session.providerSessionId,
        providerSession: {
          id: session.providerSessionId,
          driver,
          providerInstanceId: instanceId,
          status: "ready",
          cwd: session.runtimePolicy.cwd ?? "/restore-safety",
          model: session.modelSelection.model,
          capabilities: CodexProviderCapabilitiesV2,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        },
        events: Stream.never,
        ensureThread: () => unsupported("ensureThread"),
        resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
        startTurn: () => unsupported("startTurn"),
        compactThread: () => unsupported("compactThread"),
        steerTurn: () => unsupported("steerTurn"),
        interruptTurn: () => unsupported("interruptTurn"),
        respondToRuntimeRequest: () => unsupported("respondToRuntimeRequest"),
        applyModelSelection: () => Effect.void,
        applyThreadTitle: () => Effect.void,
        stopSubagent: () => unsupported("stopSubagent"),
        unloadThread: () => Effect.void,
        readThreadSnapshot: () => unsupported("readThreadSnapshot"),
        rollbackThread: ({ providerThread }) =>
          Effect.sync(() => {
            onRollback?.();
            return { providerThread, messages: [], runtimeRequests: [] };
          }),
        forkThread: () => unsupported("forkThread"),
        close: Effect.void,
      })),
  };
};

const makeRollbackTestLayer = (input: {
  readonly worktreesDir: string;
  readonly fallbackCwd: string;
  readonly onRollback?: () => void;
}) => {
  const layerNode = NodeServices.layer;
  const layerDb = SqlitePersistence.layerMemory;
  const layerConfig = Layer.effect(
    ServerConfig.ServerConfig,
    Effect.map(ServerConfig.ServerConfig, (config) => ({
      ...config,
      worktreesDir: input.worktreesDir,
    })),
  ).pipe(
    Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-restore-safety-" })),
    Layer.provide(layerNode),
  );
  const layerVcsProcess = VcsProcess.layer.pipe(Layer.provide(layerNode));
  const layerVcsRegistry = VcsDriverRegistry.layer.pipe(Layer.provide(layerVcsProcess));
  const layerGit = GitVcsDriver.layer.pipe(
    Layer.provideMerge(layerConfig),
    Layer.provide(layerNode),
  );
  const layerProjections = ProjectionStore.layer.pipe(Layer.provideMerge(layerDb));
  const layerProjects = ProjectStore.layer.pipe(Layer.provide(layerDb));
  const layerEventSink = EventSink.layer.pipe(
    Layer.provide(
      Layer.mergeAll(EventStore.layer.pipe(Layer.provide(layerDb)), layerProjections, layerDb),
    ),
  );
  const layerCheckpointStore = CheckpointStore.layer.pipe(
    Layer.provide(layerVcsRegistry),
    Layer.provide(layerNode),
  );
  const layerTaskFolderStore = TaskFolderStore.layer.pipe(
    Layer.provide(layerDb),
    Layer.provide(layerNode),
  );
  const layerCheckpoints = Layer.fresh(CheckpointService.layer).pipe(
    Layer.provide(
      Layer.mergeAll(
        IdAllocator.layer,
        layerCheckpointStore,
        WorkspaceFolders.layer.pipe(
          Layer.provide(
            Layer.mergeAll(layerProjects, layerNoTaskFolders, layerTaskFolderStore, layerGit),
          ),
          Layer.provide(layerNode),
        ),
      ),
    ),
    Layer.provide(layerNode),
  );
  const layerWorkflow = GitWorkflowService.layerGitOnly.pipe(
    Layer.provide(Layer.mergeAll(layerGit, layerVcsRegistry)),
    Layer.provide(layerNode),
  );
  const layerSessionManager = Layer.effect(
    ProviderSessionManager.ProviderSessionManagerV2,
    ProviderSessionManager.ProviderSessionManagerV2,
  ).pipe(
    Layer.provide(
      ProviderReplayHarness.layerWithRegistry(
        { name: "restore-safety" },
        ProviderAdapterRegistry.layerFromAdapters([makeRollbackAdapter(input.onRollback)]),
        { databaseLayer: layerDb, runEffectWorker: false },
      ),
    ),
  );
  const layerRuntimePolicy = Layer.succeed(
    RuntimePolicy.RuntimePolicyV2,
    RuntimePolicy.RuntimePolicyV2.of({
      resolve: (request) =>
        Effect.succeed({
          runtimeMode: request.thread.runtimeMode,
          interactionMode: request.thread.interactionMode,
          cwd: request.thread.worktreePath ?? input.fallbackCwd,
        }),
    }),
  );
  return Layer.mergeAll(
    layerGit,
    layerVcsProcess,
    layerProjections,
    layerProjects,
    layerCheckpoints,
    IdAllocator.layer,
    Layer.fresh(CheckpointRollbackService.layer).pipe(
      Layer.provide(
        Layer.mergeAll(
          layerCheckpoints,
          layerEventSink,
          layerWorkflow,
          IdAllocator.layer,
          layerProjections,
          layerProjects,
          layerNoTaskFolders,
          layerConfig,
          ServerSettings.layerTest(),
          ThreadCommandExecutor.layer,
          layerSessionManager,
          layerRuntimePolicy,
        ),
      ),
      Layer.provide(layerNode),
    ),
  ).pipe(Layer.provideMerge(Layer.mergeAll(NodeCrypto.layer, layerNode)));
};

const initGitRepo = (cwd: string, files: Record<string, string>) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const vcsProcess = yield* VcsProcess.VcsProcess;
    const git = (...args: ReadonlyArray<string>) =>
      vcsProcess
        .run({ operation: "test.git", command: "git", cwd, args })
        .pipe(Effect.asVoid, Effect.orDie);
    yield* fs.makeDirectory(cwd, { recursive: true });
    for (const [relativePath, content] of Object.entries(files)) {
      const target = path.join(cwd, relativePath);
      yield* fs.makeDirectory(path.dirname(target), { recursive: true });
      yield* fs.writeFileString(target, content);
    }
    yield* git("init", "-b", "main");
    yield* git("config", "user.email", "restore-safety@test.local");
    yield* git("config", "user.name", "Restore Safety");
    yield* git("add", ".");
    yield* git("commit", "-m", "initial commit");
    return git;
  });

const seedRollbackThread = Effect.fnUntraced(function* (input: {
  readonly prefix: string;
  readonly projectRoot: string;
  readonly worktreePath: string;
  readonly branch: string | null;
  readonly now: DateTime.Utc;
  readonly nowIso: string;
}) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projects = yield* ProjectStore.ProjectStoreV2;
  const checkpoints = yield* CheckpointService.CheckpointServiceV2;
  const threadId = ThreadId.make(`${input.prefix}:thread`);
  const projectId = ProjectId.make(`${input.prefix}:project`);
  const providerThreadId = ProviderThreadId.make(`${input.prefix}:provider`);
  const providerSessionId = ProviderSessionId.make(`${input.prefix}:session`);
  const checkpointId = CheckpointId.make(`${input.prefix}:checkpoint`);
  const scopeId = CheckpointScopeId.make(`${input.prefix}:scope`);
  const rootNodeId = NodeId.make(`${input.prefix}:root-node`);
  const laterRunId = RunId.make(`${input.prefix}:later-run`);
  const scope: OrchestrationV2CheckpointScope = {
    id: scopeId,
    threadId,
    runId: laterRunId,
    nodeId: rootNodeId,
    parentScopeId: null,
    providerThreadId,
    kind: "root_run",
    ordinalWithinParent: 0,
    advancesAppRunCount: true,
    cwd: input.worktreePath,
    createdAt: input.now,
  };
  yield* checkpoints.captureBaseline({ scope, ordinalWithinScope: 0 });
  const baselineRef = yield* CheckpointService.checkpointRefForScopeOrdinal({
    scopeId,
    ordinalWithinScope: 0,
  });
  yield* projects.apply({
    sequence: 1,
    eventId: EventId.make(`event:${input.prefix}:project`),
    aggregateKind: "project",
    aggregateId: projectId,
    commandId: null,
    causationEventId: null,
    correlationId: null,
    metadata: {},
    type: "project.created",
    occurredAt: input.nowIso,
    payload: {
      projectId,
      title: input.prefix,
      workspaceRoot: input.projectRoot,
      defaultModelSelection: null,
      scripts: [],
      createdAt: input.nowIso,
      updatedAt: input.nowIso,
    },
  });
  yield* projections.apply({
    id: EventId.make(`event:${input.prefix}:thread`),
    type: "thread.created",
    threadId,
    providerInstanceId: instanceId,
    occurredAt: input.now,
    payload: {
      id: threadId,
      createdBy: "user",
      creationSource: "web",
      projectId,
      title: input.prefix,
      providerInstanceId: instanceId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: input.branch,
      worktreePath: input.worktreePath,
      activeProviderThreadId: providerThreadId,
      lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
      forkedFrom: null,
      createdAt: input.now,
      updatedAt: input.now,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    },
  });
  yield* projections.apply({
    id: EventId.make(`event:${input.prefix}:provider-thread`),
    type: "provider-thread.updated",
    threadId,
    driver,
    providerInstanceId: instanceId,
    occurredAt: input.now,
    payload: {
      id: providerThreadId,
      driver,
      providerInstanceId: instanceId,
      providerSessionId,
      appThreadId: threadId,
      ownerNodeId: null,
      nativeThreadRef: { driver, nativeId: "restore-native-thread", strength: "strong" },
      nativeConversationHeadRef: null,
      status: "idle",
      firstRunOrdinal: 1,
      lastRunOrdinal: 1,
      handoffIds: [],
      forkedFrom: null,
      createdAt: input.now,
      updatedAt: input.now,
    },
  });
  yield* projections.apply({
    id: EventId.make(`event:${input.prefix}:scope`),
    type: "checkpoint-scope.created",
    threadId,
    runId: laterRunId,
    nodeId: rootNodeId,
    occurredAt: input.now,
    payload: scope,
  });
  yield* projections.apply({
    id: EventId.make(`event:${input.prefix}:baseline`),
    type: "checkpoint.captured",
    threadId,
    nodeId: rootNodeId,
    occurredAt: input.now,
    payload: {
      id: checkpointId,
      scopeId,
      threadId,
      runId: null,
      nodeId: rootNodeId,
      parentCheckpointId: null,
      ordinalWithinScope: 0,
      appRunOrdinal: null,
      ref: baselineRef,
      status: "ready",
      files: [],
      capturedAt: input.now,
    },
  });
  yield* projections.apply({
    id: EventId.make(`event:${input.prefix}:run`),
    type: "run.created",
    threadId,
    runId: laterRunId,
    nodeId: rootNodeId,
    providerInstanceId: instanceId,
    occurredAt: input.now,
    payload: {
      id: laterRunId,
      threadId,
      ordinal: 1,
      providerInstanceId: instanceId,
      modelSelection,
      providerThreadId,
      userMessageId: MessageId.make(`message:${input.prefix}:1`),
      rootNodeId,
      activeAttemptId: null,
      status: "completed",
      requestedAt: input.now,
      startedAt: input.now,
      completedAt: input.now,
      checkpointId: null,
      contextHandoffId: null,
    },
  });
  return { threadId, projectId, providerThreadId, checkpointId, scopeId };
});

it.effect.each([
  "nested",
  "ancestor",
  "provider",
  "sibling",
  "shared-provider",
  "conversation",
] as const)("preserves overlapping workspace files, owner=%s", (owner) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const parent = yield* fs.realPath(
      yield* fs.makeTempDirectoryScoped({ prefix: "t3-v2-restore-" }),
    );
    const cwd = path.join(parent, "worktree");
    const nested = path.join(cwd, "nested");
    const sibling = path.join(parent, "worktree2");
    const rollbackCalls: string[] = [];
    const layerTest = makeRollbackTestLayer({
      worktreesDir: path.join(parent, "managed-worktrees"),
      fallbackCwd: parent,
      onRollback: () => rollbackCalls.push("provider"),
    });

    yield* Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const service = yield* CheckpointRollbackService.CheckpointRollbackServiceV2;
      const now = DateTime.makeUnsafe("2026-09-08T12:00:00.000Z");
      const nowIso = "2026-09-08T12:00:00.000Z";

      yield* initGitRepo(cwd, { "README.md": "start\n" });
      yield* fs.makeDirectory(sibling, { recursive: true });
      const seeded = yield* seedRollbackThread({
        prefix: "restore-current",
        projectRoot: parent,
        worktreePath: cwd,
        branch: null,
        now,
        nowIso,
      });

      yield* fs.makeDirectory(nested, { recursive: true });
      const otherFile = path.join(nested, "other-thread.txt");
      yield* fs.writeFileString(otherFile, "other thread's uncommitted work");
      const otherId = ThreadId.make("restore-other");

      yield* projections.apply({
        id: EventId.make("event:restore:other-thread"),
        type: "thread.created",
        threadId: otherId,
        providerInstanceId: instanceId,
        occurredAt: now,
        payload: {
          id: otherId,
          createdBy: "user",
          creationSource: "web",
          projectId: seeded.projectId,
          title: "Restore other",
          providerInstanceId: instanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath:
            owner === "ancestor" || owner === "conversation"
              ? parent
              : owner === "nested"
                ? nested
                : sibling,
          activeProviderThreadId: null,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: otherId },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      });
      if (owner === "provider" || owner === "shared-provider") {
        yield* projections.apply({
          id: EventId.make("event:restore:other-session"),
          type: "provider-session.attached",
          threadId: otherId,
          driver,
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            id: ProviderSessionId.make("restore-other-session"),
            driver,
            providerInstanceId: instanceId,
            status: "running",
            cwd: owner === "shared-provider" ? cwd : nested,
            model: modelSelection.model,
            capabilities: {
              ...CodexProviderCapabilitiesV2,
              sessions: {
                ...CodexProviderCapabilitiesV2.sessions,
                supportsMultipleProviderThreadsPerSession: owner === "shared-provider",
              },
            },
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
        });
      }

      const restoreFiles = owner !== "conversation";
      const rejected = !["sibling", "shared-provider", "conversation"].includes(owner);
      const execute = service.execute({
        threadId: seeded.threadId,
        providerThreadId: seeded.providerThreadId,
        checkpointId: seeded.checkpointId,
        scopeId: seeded.scopeId,
        restoreFiles,
      });
      if (rejected) {
        const error = yield* execute.pipe(Effect.flip);
        assert.equal(error.reason, "shared-workspace");
        assert.deepEqual(rollbackCalls, []);
        assert.equal(yield* fs.readFileString(otherFile), "other thread's uncommitted work");
      } else {
        yield* execute;
        assert.deepEqual(rollbackCalls, ["provider"]);
        assert.equal(yield* fs.exists(otherFile), !restoreFiles);
      }
    }).pipe(Effect.provide(layerTest));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("lets rollback recreate a worktree storage cleanup removed", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const parent = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-v2-restore-removed-" });
    const worktreePath = path.join(parent, "worktree");
    const isolated = yield* isCheckpointRestoreIsolated(
      { id: ThreadId.make("restore-removed"), worktreePath },
      { cwd: worktreePath },
      null,
      {
        fileSystem,
        path,
        projections: {
          getShellSnapshot: () => Effect.succeed({ threads: [], archivedThreads: [] }),
        } as never,
        projects: {} as never,
      },
    );
    assert.isTrue(isolated);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("counts a task folder's repository worktrees as part of what a restore changes", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const parent = yield* fileSystem.realPath(
      yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-v2-restore-task-folder-" }),
    );
    // The worktrees directory is reached through a symlink; the other thread holds the real path.
    const real = path.join(parent, "real", "task");
    const named = path.join(parent, "linked", "task");
    yield* fileSystem.makeDirectory(path.join(real, "shop"), { recursive: true });
    yield* fileSystem.makeDirectory(path.join(real, "web"));
    yield* fileSystem.symlink(path.join(parent, "real"), path.join(parent, "linked"));
    const worktreePath = path.join(named, "shop");
    const other = {
      id: ThreadId.make("restore-task-folder-other"),
      projectId: ProjectId.make("restore-project"),
      deletedAt: null,
      worktreePath: path.join(real, "web"),
      activeRunId: null,
      lineage: {},
    };
    const isolated = (repositories: ReadonlyArray<string>) =>
      isCheckpointRestoreIsolated(
        { id: ThreadId.make("restore-task-folder"), worktreePath },
        { cwd: path.join(real, "shop") },
        {
          repositories: repositories.map((folder) => ({
            repositoryPath: "/tracked/web",
            worktreePath: folder,
            name: "web",
          })),
        },
        {
          fileSystem,
          path,
          projections: {
            getShellSnapshot: () => Effect.succeed({ threads: [other], archivedThreads: [] }),
            getCheckpointContext: () => Effect.succeed({ checkpointScopes: [] }),
            getThreadProviderContext: () => Effect.succeed({ providerSessions: [] }),
          } as never,
          projects: {} as never,
        },
      );

    assert.isTrue(yield* isolated([]));
    assert.isFalse(yield* isolated([path.join(named, "web")]));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect.each([
  { sideChat: "answering questions", running: false, toolItems: 0, isolated: true },
  { sideChat: "running", running: true, toolItems: 0, isolated: false },
  { sideChat: "after running tools", running: false, toolItems: 1, isolated: false },
] as const)(
  "a side chat $sideChat shares the parent's worktree: $isolated",
  ({ running, toolItems, isolated }) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const worktreePath = yield* fileSystem.makeTempDirectoryScoped({
        prefix: "t3-v2-restore-side-chat-",
      });
      const parentId = ThreadId.make("restore-side-chat-parent");
      const sideChat = {
        id: ThreadId.make("restore-side-chat"),
        projectId: ProjectId.make("restore-project"),
        deletedAt: null,
        worktreePath,
        activeRunId: running ? "side-chat-run" : null,
        lineage: {
          parentThreadId: parentId,
          relationshipToParent: "fork",
          rootThreadId: parentId,
          sideChat: true,
        },
      };
      const result = yield* isCheckpointRestoreIsolated(
        { id: parentId, worktreePath },
        { cwd: worktreePath },
        null,
        {
          fileSystem,
          path,
          projections: {
            getShellSnapshot: () => Effect.succeed({ threads: [sideChat], archivedThreads: [] }),
            getThreadRecords: () =>
              Effect.succeed({
                turnItems: Array.from({ length: toolItems }, () => ({ type: "command_execution" })),
              }),
            getCheckpointContext: () => Effect.succeed({ checkpointScopes: [] }),
            getThreadProviderContext: () => Effect.succeed({ providerSessions: [] }),
          } as never,
          projects: {} as never,
        },
      );
      assert.equal(result, isolated);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect.each([
  { name: "completed child", isolated: true },
  { name: "completed native child", isolated: true },
  { name: "interrupted native child", isolated: true },
  { name: "native child with failed task", isolated: false },
  { name: "cancelled child", isolated: true },
  { name: "interrupted child with running file change", isolated: false },
  { name: "native child with running tool", isolated: false },
  { name: "native child with provider background task", isolated: false },
  { name: "native child with parent background task", isolated: false },
  { name: "native child with another provider parent task", isolated: true },
  { name: "native child grandchild with root background task", isolated: false },
  { name: "missing task record", isolated: false },
  { name: "task belongs to another child", isolated: false },
  { name: "completed child with pending task", isolated: false },
  { name: "grandchild through fork", isolated: false },
  { name: "completed grandchild", isolated: true },
  { name: "unrelated child", isolated: false },
  { name: "running child", isolated: false },
  { name: "held queue", isolated: false },
  { name: "failed child", isolated: false },
  { name: "cyclic ancestry", isolated: false },
] as const)("parent file restore with $name: $isolated", ({ name, isolated }) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const worktreePath = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-restore-child-" });
    const parentId = ThreadId.make("restore-parent");
    const childId = ThreadId.make("restore-child");
    const ancestorId = ThreadId.make("restore-ancestor");
    const child = {
      id: childId,
      projectId: ProjectId.make("restore-project"),
      deletedAt: null,
      worktreePath,
      activeRunId: name === "running child" ? "child-run" : null,
      activityRunStatus: null,
      latestRunId: name.includes("native child") ? null : "child-run",
      creationSource: name.includes("native child") ? "provider" : "user",
      forkedFrom: { type: "node", nodeId: "child-task" },
      status: name.includes("native child")
        ? "idle"
        : name === "running child"
          ? "running"
          : name === "failed child"
            ? "failed"
            : name === "interrupted child with running file change"
              ? "interrupted"
              : name === "cancelled child"
                ? "cancelled"
                : "completed",
      pendingRuntimeRequest: null,
      pendingBackgroundTasks: [],
      lineage: {
        parentThreadId:
          name === "completed grandchild" ||
          name === "native child grandchild with root background task" ||
          name === "grandchild through fork" ||
          name === "cyclic ancestry"
            ? ancestorId
            : name === "unrelated child"
              ? ThreadId.make("another-parent")
              : parentId,
        relationshipToParent: "subagent",
        rootThreadId: parentId,
      },
    };
    const ancestor = {
      ...child,
      id: ancestorId,
      forkedFrom: { type: "node", nodeId: "ancestor-task" },
      lineage: {
        ...child.lineage,
        relationshipToParent: name === "grandchild through fork" ? "fork" : "subagent",
        parentThreadId: name === "cyclic ancestry" ? childId : parentId,
      },
    };
    const children =
      name === "completed grandchild" ||
      name === "native child grandchild with root background task" ||
      name === "grandchild through fork" ||
      name === "cyclic ancestry"
        ? [child, ancestor]
        : [child];
    const projections = {
      getShellSnapshot: () =>
        Effect.succeed({
          threads: children,
          archivedThreads: [],
        }),
      getCheckpointContext: () =>
        Effect.succeed({
          checkpointScopes: [],
          runs: name === "held queue" ? [{ status: "queued" }] : [],
        }),
      getThreadProviderContext: () => Effect.succeed({ providerSessions: [] }),
      getThreadRecords: (
        _threadId: unknown,
        _fields: readonly string[],
        filter: { subagentIds?: string[]; turnItemStatuses?: string[] } = {},
      ) =>
        Effect.succeed({
          providerThreads:
            _threadId === parentId &&
            (name.includes("parent") ||
              name === "native child grandchild with root background task") &&
            name.includes("native child")
              ? [
                  {
                    providerInstanceId:
                      name === "native child with another provider parent task"
                        ? "other-provider"
                        : "claude",
                    status: "idle",
                    pendingBackgroundTasks: [{ taskId: "background", kind: "command" }],
                  },
                ]
              : name === "native child with provider background task"
                ? [{ status: "idle", pendingBackgroundTasks: [{ taskId: "background" }] }]
                : [],
          turnItems:
            filter.turnItemStatuses === undefined
              ? []
              : name === "native child with running tool"
                ? [{ type: "command_execution", status: "running" }]
                : name === "interrupted child with running file change"
                  ? [{ type: "file_change", status: "running" }]
                  : [],
          subagents:
            name === "missing task record"
              ? []
              : [
                  {
                    id: filter.subagentIds?.[0],
                    providerInstanceId: "claude",
                    nativeTaskRef: { nativeId: "native-task" },
                    childThreadId:
                      name === "task belongs to another child"
                        ? "another-child"
                        : filter.subagentIds?.[0] === "ancestor-task"
                          ? ancestorId
                          : childId,
                    origin: name.includes("native child") ? "provider_native" : "app_owned",
                    status:
                      name === "completed child with pending task"
                        ? "running"
                        : name.startsWith("interrupted")
                          ? "interrupted"
                          : name === "cancelled child"
                            ? "cancelled"
                            : name === "native child with failed task"
                              ? "failed"
                              : "completed",
                  },
                ],
        }),
    };
    const result = yield* isCheckpointRestoreIsolated(
      { id: parentId, worktreePath },
      { cwd: worktreePath },
      null,
      { fileSystem, path, projections: projections as never, projects: {} as never },
    );
    assert.equal(result, isolated);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect(
  "keeps ignored files when a file rewind recreates a worktree that lost its checkout",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const parent = yield* fs.realPath(
        yield* fs.makeTempDirectoryScoped({ prefix: "t3-v2-restore-leftover-" }),
      );
      const repoDir = path.join(parent, "repo");
      const worktreesDir = path.join(parent, "worktrees");
      const worktreePath = path.join(worktreesDir, "repo", "feature");
      const layerTest = makeRollbackTestLayer({ worktreesDir, fallbackCwd: repoDir });

      yield* Effect.gen(function* () {
        const service = yield* CheckpointRollbackService.CheckpointRollbackServiceV2;
        const now = DateTime.makeUnsafe("2026-09-08T12:00:00.000Z");
        const nowIso = "2026-09-08T12:00:00.000Z";

        const git = yield* initGitRepo(repoDir, {
          ".gitignore": ".env.local\n",
          "README.md": "start\n",
        });
        yield* fs.makeDirectory(path.dirname(worktreePath), { recursive: true });
        yield* git("worktree", "add", "-b", "feature", worktreePath);

        const seeded = yield* seedRollbackThread({
          prefix: "restore-leftover",
          projectRoot: repoDir,
          worktreePath,
          branch: "feature",
          now,
          nowIso,
        });

        // The removal that stopped partway took `.git`; the ignored file is still there.
        yield* fs.writeFileString(path.join(worktreePath, "README.md"), "dirty\n");
        yield* fs.remove(path.join(worktreePath, ".git"), { recursive: true, force: true });
        yield* fs.writeFileString(path.join(worktreePath, ".env.local"), "SECRET=1\n");

        yield* service.execute({
          threadId: seeded.threadId,
          providerThreadId: seeded.providerThreadId,
          checkpointId: seeded.checkpointId,
          scopeId: seeded.scopeId,
          restoreFiles: true,
        });
        assert.isTrue(yield* fs.exists(path.join(worktreePath, ".git")));
        assert.equal(yield* fs.readFileString(path.join(worktreePath, ".env.local")), "SECRET=1\n");
        assert.equal(yield* fs.readFileString(path.join(worktreePath, "README.md")), "start\n");
      }).pipe(Effect.provide(layerTest));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
