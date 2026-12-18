import { assert, it } from "@effect/vitest";
import {
  CheckpointId,
  CheckpointScopeId,
  CommandId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  type ServerProvider,
  ThreadId,
  TurnItemId,
  VcsProcessExitError,
} from "@t3tools/contracts";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import type { ManagedServerProvider } from "@t3tools/provider-core/server/snapshot";
import * as TextGenerationOperations from "@t3tools/provider-core/server/textGenerationOperations";
import * as Quiescence from "@t3tools/shared/Quiescence";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as SqlError from "effect/sql/SqlError";
import * as TestClock from "effect/testing/TestClock";

import * as Calls from "../../testkit/story/Calls.ts";
import * as StubAdapter from "../../testkit/story/StubAdapter.ts";
import * as McpAppModelContext from "../mcpApps/McpAppModelContext.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CheckpointRollbackService from "./CheckpointRollbackService.ts";
import * as CheckpointService from "./CheckpointService.ts";
import * as DelegateLaunches from "./DelegateLaunches.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderTurnControlService from "./ProviderTurnControlService.ts";
import * as ProviderTurnStartService from "./ProviderTurnStartService.ts";
import * as RunFinalizationService from "./RunFinalizationService.ts";
import * as RuntimeRequestService from "./RuntimeRequestService.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import { makePersistenceLayers } from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const threadId = ThreadId.make("thread:effect-worker-restart");
const providerThreadId = ProviderThreadId.make("provider-thread:effect-worker-restart");
const runId = RunId.make("run:effect-worker-restart");
const { layerAll: layerPersistence } = makePersistenceLayers();

function makeExecutorLayer(input: {
  readonly continueAfterRestart?: boolean;
  readonly rollback?: CheckpointRollbackService.CheckpointRollbackServiceV2Shape["execute"];
  readonly decorateThreads: (
    threads: ThreadManagementService.ThreadManagementService["Service"],
  ) => ThreadManagementService.ThreadManagementService["Service"];
}) {
  const layerDatabase = SqlitePersistence.layerMemory;
  const baseRuntime = ProviderReplayHarness.layerWithRegistry(
    { name: "effect-worker-executor" },
    ProviderAdapterRegistry.layerFromAdapters([]),
    {
      databaseLayer: layerDatabase,
      runEffectWorker: false,
      settings:
        input.continueAfterRestart === true ? { continueThreadsAfterServerUpdate: true } : {},
    },
  );
  const decoratedThreads = Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      return ThreadManagementService.ThreadManagementService.of(input.decorateThreads(threads));
    }),
  ).pipe(Layer.provide(baseRuntime));
  const overrides = Layer.mergeAll(
    decoratedThreads,
    ServerSettings.layerTest(
      input.continueAfterRestart === true ? { continueThreadsAfterServerUpdate: true } : {},
    ),
    ProviderTurnControlService.layer.pipe(
      Layer.provide(McpAppModelContext.layer.pipe(Layer.provide(layerDatabase))),
      Layer.provide(baseRuntime),
    ),
    Layer.succeed(
      ProviderTurnStartService.ProviderTurnStartServiceV2,
      ProviderTurnStartService.ProviderTurnStartServiceV2.of({
        failStartingRun: () => Effect.void,
        start: () => Effect.void,
      }),
    ),
    Layer.succeed(
      RunFinalizationService.RunFinalizationService,
      RunFinalizationService.RunFinalizationService.of({ finalize: () => Effect.void }),
    ),
    Layer.succeed(
      RuntimeRequestService.RuntimeRequestServiceV2,
      RuntimeRequestService.RuntimeRequestServiceV2.of({ respond: () => Effect.void }),
    ),
    Layer.succeed(
      CheckpointRollbackService.CheckpointRollbackServiceV2,
      CheckpointRollbackService.CheckpointRollbackServiceV2.of({
        execute: input.rollback ?? (() => Effect.void),
      }),
    ),
  );
  return Layer.fresh(EffectWorker.layerExecutor).pipe(
    Layer.provide(Layer.merge(baseRuntime, overrides)),
  );
}

it.effect(
  "a 429 delays only that provider and retries rotate parents at the configured capacity",
  () =>
    Effect.gen(function* () {
      const launches = yield* DelegateLaunches.DelegateLaunches;
      const instance = ProviderInstanceId.make("codex");
      const context = { timedRetries: new Map<string, number>() };
      const limit = {
        id: TurnItemId.make("retry"),
        providerThreadId,
        startedAt: yield* DateTime.now,
        failure: {
          class: "transport_error",
          code: "responseStreamDisconnected",
          message: "exceeded retry limit, last status: 429 Too Many Requests",
          retryable: true,
        },
        retry: { attempt: 1, maxAttempts: null, retryDelayMs: 10_000 },
      } as const;
      yield* launches.observe(
        instance,
        {
          ...limit,
          status: "running",
          updatedAt: yield* DateTime.now,
        },
        context,
      );
      const slot = { capacity: 1, release: Effect.void };
      const started: number[] = [];
      const first = yield* Deferred.make<void>();
      const batch = yield* Effect.forEach(
        [threadId, threadId, ThreadId.make("other-parent")],
        (parent, index) =>
          Effect.gen(function* () {
            const attempt = RunAttemptId.make(String(index));
            const { valid } = yield* launches.acquire(instance, parent, attempt, slot);
            assert.isTrue(yield* valid);
            started.push(index);
            if (index === 0) yield* Deferred.await(first);
            yield* launches.finish(attempt, true);
          }).pipe(Effect.scoped),
        { concurrency: "unbounded" },
      ).pipe(Effect.forkScoped);
      yield* TestClock.adjust(9_999);
      // A failed continuation emits both a failed retry item and the turn terminal.
      const failed = { ...limit, status: "failed", updatedAt: yield* DateTime.now } as const;
      yield* launches.observe(instance, failed, context);
      yield* launches.observe(
        instance,
        { ...failed, id: TurnItemId.make("continuation") },
        context,
      );
      const independent = yield* launches
        .acquire(ProviderInstanceId.make("other"), threadId, RunAttemptId.make("other"), slot)
        .pipe(
          Effect.flatMap((admission) => admission.valid),
          Effect.scoped,
        );
      assert.isTrue(independent);
      assert.deepEqual(started, []);
      yield* TestClock.adjust(1);
      assert.deepEqual(started, [0]);
      yield* TestClock.adjust("65 seconds");
      assert.deepEqual(started, [0]);
      yield* Deferred.succeed(first, undefined);
      yield* TestClock.adjust(1);
      assert.deepEqual(started, [0, 2]);
      yield* TestClock.adjust("1 second");
      yield* Fiber.join(batch);
      assert.deepEqual(started, [0, 2, 1]);
    }).pipe(
      Effect.provide(
        DelegateLaunches.layer.pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty)),
      ),
    ),
);

const makeAntigravityTestLayer = (input: {
  readonly instanceId: ProviderInstanceId;
  readonly snapshotRef: { current: ServerProvider };
  readonly changes?: PubSub.PubSub<ReadonlyArray<ServerProvider>>;
}) => {
  const driver = ProviderDriverKind.make("antigravity");
  const snapshot: ManagedServerProvider = {
    resolveMaintenance: () => Effect.succeed({ provider: driver, packageName: null, update: null }),
    getSnapshot: Effect.sync(() => input.snapshotRef.current),
    refresh: Effect.sync(() => input.snapshotRef.current),
    streamChanges: Stream.empty,
    applyUsageLimits: () => Effect.void,
  };
  const instance: ProviderInstance = {
    instanceId: input.instanceId,
    driverKind: driver,
    continuationIdentity: { driverKind: driver, continuationKey: input.instanceId },
    displayName: undefined,
    enabled: true,
    auth: {
      credentialBinding: { owner: "t3", key: "agy-test-profile" },
      start: () => Effect.die("unused"),
      complete: () => Effect.die("unused"),
      cancel: () => Effect.die("unused"),
      logout: () => Effect.die("unused"),
      subscribe: () => Stream.empty,
    },
    snapshot,
    orchestrationAdapter: StubAdapter.make({
      key: input.instanceId,
      config: { driver },
      calls: Calls.make(Quiescence.makeController().tracker),
      turns: new Map(),
    }),
    textGeneration: TextGenerationOperations.fromRunner("antigravity-test", () =>
      Effect.die("unused"),
    ),
  };
  const instanceRegistry = Layer.effect(
    ProviderInstanceRegistry.ProviderInstanceRegistry,
    Effect.map(ProviderInstanceRegistry.ProviderInstanceRegistry, (empty) =>
      ProviderInstanceRegistry.ProviderInstanceRegistry.of({
        ...empty,
        listInstances: Effect.succeed([instance]),
        getInstance: (id) => Effect.succeed(id === input.instanceId ? instance : undefined),
      }),
    ),
  ).pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty));
  const providerRegistry = Layer.effect(
    ProviderRegistry.ProviderRegistry,
    Effect.map(ProviderRegistry.ProviderRegistry, (empty) =>
      ProviderRegistry.ProviderRegistry.of({
        ...empty,
        getProviders: Effect.sync(() => [input.snapshotRef.current]),
        streamChanges: input.changes ? Stream.fromPubSub(input.changes) : Stream.empty,
      }),
    ),
  ).pipe(Layer.provide(ProviderRegistry.layerEmpty));
  const deps = Layer.merge(instanceRegistry, providerRegistry);
  return DelegateLaunches.layer.pipe(Layer.provide(deps), Layer.provideMerge(deps));
};

const antigravityTestSnapshot = (
  instanceId: ProviderInstanceId,
  usageLimits?: ServerProvider["usageLimits"],
): ServerProvider => ({
  instanceId,
  driver: ProviderDriverKind.make("antigravity"),
  enabled: true,
  installed: true,
  status: "ready",
  auth: { status: "authenticated", type: "oauth-personal" },
  version: null,
  checkedAt: "2026-12-18T12:00:00.000Z",
  models: [
    {
      slug: "gemini-4-hydrogen",
      name: "Gemini 4 Hydrogen",
      isCustom: false,
      aliases: ["antigravity-default"],
      capabilities: null,
    },
    { slug: "gemini-4-neon", name: "Gemini 4 Neon", isCustom: false, capabilities: null },
    { slug: "claude-opus-5-5", name: "Claude Opus 5.5", isCustom: false, capabilities: null },
    { slug: "gpt-oss-120b", name: "GPT OSS 120B", isCustom: false, capabilities: null },
  ],
  slashCommands: [],
  skills: [],
  ...(usageLimits ? { usageLimits } : {}),
});

it.effect(
  "antigravity claude-opus-5-5 usage_limit (even unscoped or restored) leaves gemini delegates unblocked",
  () =>
    Effect.gen(function* () {
      const instanceId = ProviderInstanceId.make("antigravity_test_20");
      const snapshotRef = {
        current: antigravityTestSnapshot(instanceId, {
          checkedAt: "2026-12-18T12:00:00.000Z",
          windows: [],
          needsUsageAccess: true,
        }),
      };
      yield* Effect.gen(function* () {
        const launches = yield* DelegateLaunches.DelegateLaunches;
        const now = yield* DateTime.now;
        const sevenDayReset = DateTime.formatIso(DateTime.add(now, { days: 7 }));
        const slot = { capacity: 4, release: Effect.void };

        // 1. Live turn failure with pool-scoped modelCooldown (matches AntigravityAdapter output).
        yield* launches.observe(
          instanceId,
          {
            id: TurnItemId.make("opus-limit"),
            providerThreadId,
            startedAt: now,
            status: "failed",
            failure: {
              class: "usage_limit",
              code: "QUOTA_EXHAUSTED",
              message: "You have reached your Antigravity quota for this period.",
              retryable: true,
              resetAt: sevenDayReset,
            },
            updatedAt: now,
          },
          {
            timedRetries: new Map(),
            model: "claude-opus-5-5",
            modelCooldown: {
              model: "claude-opus-5-5",
              resetAt: sevenDayReset,
              windowId: "3p-pool",
            },
          },
        );

        const blocks = yield* launches.quotaBlocks;
        assert.deepEqual(blocks, [
          [instanceId, "claude-opus-5-5"],
          [instanceId, "gpt-oss-120b"],
        ]);

        const started: string[] = [];
        const gemini = yield* Effect.forEach(
          ["gemini-4-hydrogen", "gemini-4-neon", "antigravity-default"],
          (model, index) =>
            Effect.gen(function* () {
              const attempt = RunAttemptId.make(`gemini-${index}`);
              const { valid } = yield* launches.acquire(instanceId, threadId, attempt, slot, model);
              assert.isTrue(yield* valid);
              started.push(model);
              yield* launches.finish(attempt, true);
            }).pipe(Effect.scoped),
          { concurrency: "unbounded" },
        ).pipe(Effect.forkScoped);

        const opusAttempt = RunAttemptId.make("opus-waiting");
        const opusWaiter = Effect.gen(function* () {
          const { valid } = yield* launches.acquire(
            instanceId,
            threadId,
            opusAttempt,
            slot,
            "claude-opus-5-5",
          );
          assert.isTrue(yield* valid);
          started.push("claude-opus-5-5");
          yield* launches.finish(opusAttempt, true);
        }).pipe(Effect.scoped, Effect.forkScoped);
        yield* opusWaiter;

        yield* TestClock.adjust(1);
        yield* Fiber.join(gemini);
        assert.sameMembers(started, ["gemini-4-hydrogen", "gemini-4-neon", "antigravity-default"]);

        // 2. Startup recovery replay (`restoring`) and unscoped fallback observation must also keep gemini unblocked.
        yield* launches.observe(instanceId, {
          resetAt: sevenDayReset,
          model: "claude-opus-5-5",
          updatedAt: DateTime.add(now, { seconds: 1 }),
        });
        yield* launches.observe(
          instanceId,
          {
            id: TurnItemId.make("gpt-unscoped-limit"),
            providerThreadId,
            startedAt: now,
            status: "failed",
            failure: {
              class: "usage_limit",
              code: "RESOURCE_EXHAUSTED",
              message: "Quota exhausted",
              retryable: true,
              resetAt: sevenDayReset,
            },
            updatedAt: DateTime.add(now, { seconds: 2 }),
          },
          { timedRetries: new Map(), model: "gpt-oss-120b" },
        );

        const geminiAfterRestoreAttempt = RunAttemptId.make("gemini-after-restore");
        yield* Effect.scoped(
          Effect.gen(function* () {
            const { valid } = yield* launches.acquire(
              instanceId,
              threadId,
              geminiAfterRestoreAttempt,
              slot,
              "gemini-4-hydrogen",
            );
            assert.isTrue(yield* valid);
            started.push("gemini-after-restore");
            yield* launches.finish(geminiAfterRestoreAttempt, true);
          }),
        );
        assert.include(started, "gemini-after-restore");
        assert.notInclude(started, "claude-opus-5-5");

        for (let day = 0; day < 7; day++) {
          yield* TestClock.adjust("1 day");
        }
        yield* TestClock.adjust(10);
        assert.include(started, "claude-opus-5-5");
      }).pipe(Effect.provide(makeAntigravityTestLayer({ instanceId, snapshotRef })));
    }),
);

it.effect(
  "antigravity usage snapshots isolate 3p-5h and 3p-weekly from gemini and clear when all 3p buckets recover",
  () =>
    Effect.gen(function* () {
      const instanceId = ProviderInstanceId.make("antigravity_test_12");
      const snapshotRef = {
        current: antigravityTestSnapshot(instanceId, {
          checkedAt: "2026-12-18T12:00:00.000Z",
          windows: [],
          needsUsageAccess: true,
        }),
      };
      const changes = yield* PubSub.unbounded<ReadonlyArray<ServerProvider>>();
      yield* Effect.gen(function* () {
        const launches = yield* DelegateLaunches.DelegateLaunches;
        const now = yield* DateTime.now;
        const reset7d = DateTime.formatIso(DateTime.add(now, { days: 7 }));
        const slot = { capacity: 4, release: Effect.void };

        yield* launches.observe(
          instanceId,
          {
            id: TurnItemId.make("opus-3p-limit"),
            providerThreadId,
            startedAt: now,
            status: "failed",
            failure: {
              class: "usage_limit",
              code: "QUOTA_EXHAUSTED",
              message: "Quota exhausted",
              retryable: true,
              resetAt: reset7d,
            },
            updatedAt: now,
          },
          {
            timedRetries: new Map(),
            model: "claude-opus-5-5",
            modelCooldown: {
              model: "claude-opus-5-5",
              resetAt: reset7d,
              windowId: "3p-pool",
            },
          },
        );

        const completed: string[] = [];
        const waitingOpus = yield* Effect.scoped(
          Effect.gen(function* () {
            const attempt = RunAttemptId.make("opus-waiting-snapshot");
            const { valid } = yield* launches.acquire(
              instanceId,
              threadId,
              attempt,
              slot,
              "claude-opus-5-5",
            );
            assert.isTrue(yield* valid);
            completed.push("claude-opus-5-5");
            yield* launches.finish(attempt, true);
          }),
        ).pipe(Effect.forkScoped);

        // Snapshot 1: 3p-5h refilled (0%), 3p-weekly still spent (100%), gemini-5h at 0%.
        // 3p hold must remain active while gemini stays runnable.
        snapshotRef.current = antigravityTestSnapshot(instanceId, {
          checkedAt: DateTime.formatIso(DateTime.add(now, { minutes: 1 })),
          windows: [
            {
              id: "3p-5h",
              kind: "session",
              label: "Claude/GPT · 5-hour",
              usedPercent: 0,
              resetsAt: reset7d,
            },
            {
              id: "3p-weekly",
              kind: "weekly",
              label: "Claude/GPT · Weekly",
              usedPercent: 100,
              resetsAt: reset7d,
            },
            {
              id: "gemini-5h",
              kind: "session",
              label: "Gemini · 5-hour",
              usedPercent: 0,
              resetsAt: reset7d,
            },
          ],
        });
        yield* PubSub.publish(changes, [snapshotRef.current]);
        yield* TestClock.adjust(10);

        yield* Effect.scoped(
          Effect.gen(function* () {
            const attempt = RunAttemptId.make("gemini-runs-with-3p-weekly-full");
            const { valid } = yield* launches.acquire(
              instanceId,
              threadId,
              attempt,
              slot,
              "gemini-4-hydrogen",
            );
            assert.isTrue(yield* valid);
            completed.push("gemini-4-hydrogen");
            yield* launches.finish(attempt, true);
          }),
        );
        assert.deepEqual(completed, ["gemini-4-hydrogen"]);

        // Snapshot 2: Both 3p buckets recover while gemini-5h reaches 100%.
        // Opus must wake up while gemini-4-hydrogen now blocks.
        snapshotRef.current = antigravityTestSnapshot(instanceId, {
          checkedAt: DateTime.formatIso(DateTime.add(now, { minutes: 2 })),
          windows: [
            {
              id: "3p-5h",
              kind: "session",
              label: "Claude/GPT · 5-hour",
              usedPercent: 0,
              resetsAt: reset7d,
            },
            {
              id: "3p-weekly",
              kind: "weekly",
              label: "Claude/GPT · Weekly",
              usedPercent: 0,
              resetsAt: reset7d,
            },
            {
              id: "gemini-5h",
              kind: "session",
              label: "Gemini · 5-hour",
              usedPercent: 100,
              resetsAt: reset7d,
            },
          ],
        });
        yield* PubSub.publish(changes, [snapshotRef.current]);
        yield* TestClock.adjust(10);
        yield* Fiber.join(waitingOpus);
        assert.deepEqual(completed, ["gemini-4-hydrogen", "claude-opus-5-5"]);
        assert.deepEqual(yield* launches.quotaBlocks, [
          [instanceId, "gemini-4-hydrogen"],
          [instanceId, "antigravity-default"],
          [instanceId, "gemini-4-neon"],
        ]);
      }).pipe(Effect.provide(makeAntigravityTestLayer({ instanceId, snapshotRef, changes })));
    }),
);

const lockedIndexMessage =
  "Git's index is locked. Wait for other Git operations to finish, then try again.";
const rollbackCheckpointId = CheckpointId.make("checkpoint:effect-worker-rollback");
const rollbackScopeId = CheckpointScopeId.make("checkpoint-scope:effect-worker-rollback");

it.effect("reports a rollback blocked by a held Git index lock only after the last attempt", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const timestamp = DateTime.formatIso(now);
    const failures = yield* Ref.make<ReadonlyArray<string>>([]);
    const layer = makeExecutorLayer({
      rollback: () =>
        Effect.fail(
          new CheckpointRollbackService.CheckpointRollbackExecutionError({
            reason: "unexpected-failure",
            threadId,
            providerThreadId,
            checkpointId: rollbackCheckpointId,
            cause: new CheckpointService.CheckpointRestoreError({
              scopeId: rollbackScopeId,
              checkpointId: rollbackCheckpointId,
              cause: new VcsProcessExitError({
                operation: "GitVcsDriverCore.restoreCheckpoint",
                command: "git",
                cwd: "/private/repo",
                exitCode: 128,
                detail: lockedIndexMessage,
                failureKind: "command-failed",
              }),
            }),
          }),
        ),
      decorateThreads: (threads) => ({
        ...threads,
        dispatch: (command) =>
          Ref.update(failures, (current) =>
            command.type === "checkpoint.rollback.fail" ? [...current, command.message] : current,
          ).pipe(Effect.as({ sequence: 1, storedEvents: [] })),
      }),
    });
    yield* Effect.gen(function* () {
      const executor = yield* EffectWorker.OrchestrationEffectExecutorV2;
      const rollback: EffectOutbox.OrchestrationEffectV2 = {
        id: "effect:rollback:git-lock",
        commandId: CommandId.make("command:rollback:git-lock"),
        threadId,
        request: {
          type: "provider-thread.rollback",
          providerThreadId,
          checkpointId: rollbackCheckpointId,
          scopeId: rollbackScopeId,
          restoreFiles: true,
        },
        status: "running",
        attemptCount: 1,
        availableAt: timestamp,
        leaseOwner: "test-worker",
        createdAt: timestamp,
        updatedAt: timestamp,
        completedAt: null,
        lastError: null,
      };
      yield* Effect.flip(executor.execute(rollback, { willRetry: true }));
      assert.deepEqual(yield* Ref.get(failures), []);
      yield* Effect.flip(executor.execute(rollback, { willRetry: false }));
    }).pipe(Effect.provide(layer));
    assert.deepEqual(yield* Ref.get(failures), [lockedIndexMessage]);
  }),
);

it.effect("settles a delegated child once its restart continuation fails for good", () =>
  Effect.gen(function* () {
    const timestamp = DateTime.formatIso(yield* DateTime.now);
    const recovered = yield* Ref.make<ReadonlyArray<ThreadId>>([]);
    const layer = makeExecutorLayer({
      continueAfterRestart: true,
      decorateThreads: (threads) => ({
        ...threads,
        getThreadRecords: () => Effect.fail(new Error("provider instance removed") as never),
        recoverDelegatedTask: (childThreadId) =>
          Ref.update(recovered, (ids) => [...ids, childThreadId]),
      }),
    });
    const effect: EffectOutbox.OrchestrationEffectV2 = {
      id: `effect:restart-continuation:${runId}`,
      commandId: CommandId.make("command:restart-continuation-failure"),
      threadId,
      request: { type: "provider-runtime.continue", sourceRunId: runId },
      status: "running",
      attemptCount: 1,
      availableAt: timestamp,
      leaseOwner: "test-worker",
      createdAt: timestamp,
      updatedAt: timestamp,
      completedAt: null,
      lastError: null,
    };
    yield* Effect.gen(function* () {
      const executor = yield* EffectWorker.OrchestrationEffectExecutorV2;
      assert.isTrue(
        Exit.isFailure(yield* Effect.exit(executor.execute(effect, { willRetry: true }))),
      );
      assert.deepEqual(yield* Ref.get(recovered), []);
      assert.isTrue(
        Exit.isFailure(yield* Effect.exit(executor.execute(effect, { willRetry: false }))),
      );
      assert.deepEqual(yield* Ref.get(recovered), [threadId]);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("keeps requeueing a failed claim while the database is locked", () =>
  Effect.gen(function* () {
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const effectId = "effect:worker-requeue-lock-timeout";
    const workerId = "worker-requeue-lock-timeout";
    yield* outbox.enqueue([
      {
        id: effectId,
        commandId: CommandId.make("command:worker-requeue-lock-timeout"),
        threadId,
        request: { type: "provider-runtime.continue", sourceRunId: runId },
      },
    ]);

    const lockedWrites = yield* Ref.make(3);
    const requeued = yield* Ref.make(false);
    const firstLockTimeout = yield* Deferred.make<void>();
    const layerOutbox = Layer.succeed(
      EffectOutbox.EffectOutboxV2,
      EffectOutbox.EffectOutboxV2.of({
        ...outbox,
        retry: (input) =>
          Effect.gen(function* () {
            if ((yield* Ref.getAndUpdate(lockedWrites, (count) => count - 1)) > 0) {
              yield* Deferred.succeed(firstLockTimeout, undefined);
              return yield* new EffectOutbox.EffectOutboxError({
                operation: "retry",
                effectId,
                cause: new SqlError.SqlError({
                  reason: new SqlError.LockTimeoutError({ cause: null }),
                }),
              });
            }
            const result = yield* outbox.retry(input);
            yield* Ref.set(requeued, true);
            return result;
          }),
      }),
    );
    const layerExecutor = Layer.succeed(
      EffectWorker.OrchestrationEffectExecutorV2,
      EffectWorker.OrchestrationEffectExecutorV2.of({
        execute: () =>
          Effect.fail(
            new EffectWorker.OrchestrationEffectExecutionError({
              effectId,
              effectType: "provider-runtime.continue",
              cause: "simulated database is locked",
            }),
          ),
      }),
    );
    const layerWorker = EffectWorker.layerWithOptions({ workerId }).pipe(
      Layer.provide(Layer.merge(layerOutbox, layerExecutor)),
    );

    const workerFiber = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
      Effect.flatMap((worker) => worker.runOnce()),
      Effect.provide(layerWorker),
      Effect.forkChild,
    );
    yield* Deferred.await(firstLockTimeout);
    yield* TestClock.adjust(Duration.millis(99));
    assert.isFalse(yield* Ref.get(requeued));
    yield* TestClock.adjust(Duration.seconds(1));
    yield* Effect.exit(Fiber.join(workerFiber));

    assert.isTrue(yield* Ref.get(requeued));
    const stored = yield* outbox.get(effectId);
    assert.isTrue(Option.isSome(stored));
    if (Option.isSome(stored)) {
      assert.equal(stored.value.status, "pending");
    }
  }).pipe(Effect.provide(Layer.fresh(layerPersistence))),
);

it.effect("arms cancellation before the durable pre-execution check", () =>
  Effect.gen(function* () {
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const effectId = "effect:worker-cancellation-registration-race";
    const workerId = "worker-cancellation-registration-race";
    yield* outbox.enqueue([
      {
        id: effectId,
        commandId: CommandId.make("command:worker-cancellation-registration-race"),
        threadId: ThreadId.make("thread:worker-cancellation-registration-race"),
        request: { type: "terminal.cleanup" },
      },
    ]);

    const signal = yield* Deferred.make<void>();
    let cancellationArmed = false;
    const executionCount = yield* Ref.make(0);
    const settlementCount = yield* Ref.make(0);
    const layerOutbox = Layer.succeed(
      EffectOutbox.EffectOutboxV2,
      EffectOutbox.EffectOutboxV2.of({
        ...outbox,
        awaitCancellation: () => {
          cancellationArmed = true;
          return Deferred.await(signal);
        },
        get: (id) =>
          Effect.gen(function* () {
            if (id === effectId && cancellationArmed) {
              yield* Deferred.succeed(signal, undefined);
            }
            return yield* outbox.get(id);
          }),
        succeed: (input) =>
          outbox
            .succeed(input)
            .pipe(Effect.tap(() => Ref.update(settlementCount, (count) => count + 1))),
      }),
    );
    const layerExecutor = Layer.succeed(
      EffectWorker.OrchestrationEffectExecutorV2,
      EffectWorker.OrchestrationEffectExecutorV2.of({
        execute: () =>
          Effect.yieldNow.pipe(Effect.andThen(Ref.update(executionCount, (count) => count + 1))),
      }),
    );
    const layerWorker = EffectWorker.layerWithOptions({ workerId }).pipe(
      Layer.provide(Layer.merge(layerOutbox, layerExecutor)),
    );

    const exit = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
      Effect.flatMap((worker) => worker.runOnce()),
      Effect.provide(layerWorker),
      Effect.exit,
    );

    if (Exit.isFailure(exit)) {
      assert.fail(Cause.pretty(exit.cause));
    }
    assert.equal(yield* Ref.get(executionCount), 0);
    assert.equal(yield* Ref.get(settlementCount), 0);
  }).pipe(Effect.provide(Layer.fresh(layerPersistence))),
);

it.effect("terminalizes a process-bound claim when success settlement fails", () =>
  Effect.gen(function* () {
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const effectId = "effect:worker-process-bound-settlement-failure";
    const workerId = "worker-process-bound-settlement-failure";
    yield* outbox.enqueue([
      {
        id: effectId,
        commandId: CommandId.make("command:worker-process-bound-settlement-failure"),
        threadId: ThreadId.make("thread:worker-process-bound-settlement-failure"),
        request: {
          type: "provider-turn.start",
          runId: RunId.make("run:worker-process-bound-settlement-failure"),
        },
      },
    ]);

    const retries = yield* Ref.make(0);
    const executionCount = yield* Ref.make(0);
    const layerOutbox = Layer.succeed(
      EffectOutbox.EffectOutboxV2,
      EffectOutbox.EffectOutboxV2.of({
        ...outbox,
        succeed: () =>
          Effect.fail(
            new EffectOutbox.EffectOutboxError({
              operation: "succeed",
              effectId,
              cause: "simulated success settlement failure",
            }),
          ),
        retry: (input) =>
          outbox.retry(input).pipe(Effect.tap(() => Ref.update(retries, (count) => count + 1))),
      }),
    );
    const layerExecutor = Layer.succeed(
      EffectWorker.OrchestrationEffectExecutorV2,
      EffectWorker.OrchestrationEffectExecutorV2.of({
        execute: () => Ref.update(executionCount, (count) => count + 1),
      }),
    );
    const layerWorker = EffectWorker.layerWithOptions({ workerId }).pipe(
      Layer.provide(Layer.merge(layerOutbox, layerExecutor)),
    );

    const exit = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
      Effect.flatMap((worker) => worker.runOnce()),
      Effect.provide(layerWorker),
      Effect.exit,
    );

    assert.isTrue(Exit.isFailure(exit));
    assert.equal(yield* Ref.get(executionCount), 1);
    assert.equal(yield* Ref.get(retries), 0);
    const stored = yield* outbox.get(effectId);
    assert.isTrue(Option.isSome(stored));
    if (Option.isSome(stored)) {
      assert.equal(stored.value.status, "failed");
      assert.include(stored.value.lastError ?? "", "after execution started");
      assert.include(stored.value.lastError ?? "", "simulated success settlement failure");
    }
  }).pipe(Effect.provide(Layer.fresh(layerPersistence))),
);
