import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  type ModelSelection,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  PullRequestOperationError,
  SourceControlProviderKind,
  ThreadId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  type ProviderPipeline,
  type ProviderPipelineJob,
  type ProviderPipelineSelector,
  PullRequestProviderError,
} from "@t3tools/source-control-core/server/PullRequestProvider";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import type * as PullRequestService from "../pullRequest/PullRequestService.ts";
import * as PipelineWatchService from "./PipelineWatchService.ts";

const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
} satisfies ModelSelection;
const driver = ProviderDriverKind.make("codex");
const adapter = {
  instanceId: modelSelection.instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("sessions are not used by pipeline watch tests"),
} as ProviderAdapter.ProviderAdapter["Service"];

const layerTest = Layer.mergeAll(
  ProviderReplayHarness.layerWithRegistry(
    { name: "pipeline-watch" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    {
      databaseLayer: SqlitePersistence.layerMemory,
      runEffectWorker: false,
      settings: {
        providerInstances: { [modelSelection.instanceId]: { driver, enabled: true } },
      },
    },
  ),
  SqlitePersistence.layerMemory,
).pipe(Layer.provideMerge(NodeCrypto.layer));

const job = (name: string, status = "running"): ProviderPipelineJob => ({
  name,
  stage: "apply",
  status,
  url: `https://gitlab.example.com/acme/infra/-/jobs/${name}`,
});
const pipelineUrl = "https://gitlab.example.com/acme/infra/-/pipelines/7";
const running: ProviderPipeline = {
  id: 7,
  title: "pipeline #7",
  url: pipelineUrl,
  ref: "main",
  sha: "abc",
  status: "running",
  active: [job("apply")],
  failed: [],
  manual: [],
  passed: 1,
};

type PipelineRead = ReturnType<PullRequestService.PullRequestService["Service"]["pipeline"]>;

const setup = Effect.fn(function* (name: string) {
  const engine = yield* Orchestrator.OrchestratorV2;
  const threadId = ThreadId.make(`pipeline-watch-${name}`);
  yield* engine.dispatch({
    type: "thread.create",
    createdBy: "user",
    creationSource: "web",
    commandId: CommandId.make(`${name}-create`),
    threadId,
    projectId: ProjectId.make("pipeline-watch-project"),
    title: "Pipeline",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
  });
  const host = {
    read: Effect.succeed(running) as PipelineRead,
    selectors: [] as Array<ProviderPipelineSelector>,
  };
  // Another instance on the same database stands for the server after a restart.
  const restart = () =>
    PipelineWatchService.makeWithSource({
      addressedProject: () => Effect.undefined,
      withSharedProjectReads: (effect) => effect,
      pipeline: ({ pipeline }) =>
        Effect.suspend(() => {
          host.selectors.push(pipeline);
          return host.read;
        }),
    });
  const service = yield* restart();
  const wakes = engine
    .getThreadRecords(threadId, ["messages"])
    .pipe(
      Effect.map(({ messages }) => messages.map(({ notification }) => notification?.summary ?? "")),
    );
  return { engine, threadId, host, restart, service, wakes };
});

it.layer(layerTest)("PipelineWatchService", (it) => {
  it.effect("wakes on a failure once, then when only manual jobs are left", () =>
    Effect.gen(function* () {
      const { host, service, threadId, wakes } = yield* setup("failure");
      const target = { url: pipelineUrl };
      assert.isFalse((yield* service.watch({ threadId, target })).wasWatching);
      assert.isTrue((yield* service.watch({ threadId, target })).wasWatching);
      yield* service.sweep;
      assert.deepEqual(yield* wakes, []);

      // Every job of the next stage is only created, so none is active, failed or manual.
      host.read = Effect.succeed({ ...running, active: [] });
      yield* Effect.repeat(service.sweep, { times: 3 });
      assert.deepEqual(yield* wakes, []);

      host.read = Effect.succeed({ ...running, failed: [job("plan", "failed")] });
      yield* service.sweep;
      yield* service.sweep;
      const failure = "Pipeline #7 in acme/infra: a job failed, others still run";
      assert.deepEqual(yield* wakes, [failure]);

      // The failed job was retried and passed; the parent still says it runs.
      host.read = Effect.succeed({ ...running, active: [], manual: [job("apply-prod", "manual")] });
      yield* service.sweep;
      assert.deepEqual(yield* wakes, [failure]);
      yield* service.sweep;
      const waiting = "Pipeline #7 in acme/infra: waiting for a manual job or approval";
      assert.sameMembers(yield* wakes, [failure, waiting]);

      const reads = host.selectors.length;
      yield* service.sweep;
      assert.equal(host.selectors.length, reads);
    }),
  );

  it.effect("follows a commit whose pipeline does not exist yet, and shows it on the thread", () =>
    Effect.gen(function* () {
      const { engine, host, service, threadId, wakes } = yield* setup("commit");
      host.read = Effect.succeed(null);
      yield* service.watch({
        threadId,
        target: {
          host: "gitlab.example.com",
          repository: "acme/infra",
          sha: "abc",
          ref: "main",
        },
      });
      const shown = engine.getThreadShell(threadId).pipe(
        Effect.map((thread) =>
          thread?.pendingBackgroundTasks?.map(({ description, url, awaited }) => ({
            description,
            url,
            awaited,
          })),
        ),
      );
      assert.deepEqual(yield* shown, [
        {
          description: "Watching pipeline for abc on main in acme/infra",
          url: undefined,
          awaited: true,
        },
      ]);
      yield* service.sweep;
      host.read = Effect.succeed(running);
      yield* service.sweep;
      assert.deepEqual(yield* shown, [
        { description: "Watching pipeline #7 in acme/infra", url: pipelineUrl, awaited: true },
      ]);
      host.read = Effect.succeed({ ...running, active: [], status: "success" });
      yield* service.sweep;
      yield* service.sweep;
      assert.deepEqual(host.selectors.at(-1), { id: 7 });
      assert.deepEqual(yield* wakes, ["Pipeline #7 in acme/infra: passed"]);
      const { thread } = yield* engine.getThreadRecords(threadId, []);
      assert.deepEqual(thread.pipelineWatches, []);
    }),
  );

  it.effect("reads a GitHub run by its URL, and a commit's runs as they come", () =>
    Effect.gen(function* () {
      const { engine, host, service, threadId, wakes } = yield* setup("github");
      const shown = engine
        .getThreadShell(threadId)
        .pipe(
          Effect.map((thread) =>
            thread?.pendingBackgroundTasks?.map(({ description, url }) => ({ description, url })),
          ),
        );
      const runUrl = "https://github.com/acme/app/actions/runs/31337";
      host.read = Effect.succeed({ ...running, id: 31337, title: "CI run #4", url: runUrl });
      const state = yield* service.watch({ threadId, target: { url: `${runUrl}/job/9` } });
      assert.include(state, { host: "github.com", repository: "acme/app", pipelineId: 31337 });
      assert.deepEqual(host.selectors, [{ id: 31337 }]);
      assert.deepEqual(yield* shown, [
        { description: "Watching CI run #4 in acme/app", url: runUrl },
      ]);
      assert.equal((yield* service.unwatch({ threadId, url: runUrl })).stopped, 1);

      // No single run answers for a commit: a later workflow can still join it.
      const commitUrl = "https://github.com/acme/app/commit/abc12345abc/checks";
      host.read = Effect.succeed({ ...running, id: null, title: "CI run #5", url: runUrl });
      yield* service.watch({
        threadId,
        target: { host: "github.com", repository: "acme/app", sha: "abc12345abc", ref: "main" },
      });
      host.read = Effect.succeed({
        ...running,
        id: null,
        title: "2 workflow runs for abc12345",
        url: commitUrl,
      });
      yield* service.sweep;
      assert.deepEqual(yield* shown, [
        { description: "Watching 2 workflow runs for abc12345 in acme/app", url: commitUrl },
      ]);
      host.read = Effect.succeed({
        ...running,
        id: null,
        title: "2 workflow runs for abc12345",
        url: commitUrl,
        status: "success",
        active: [],
      });
      yield* service.sweep;
      yield* service.sweep;
      assert.deepEqual(host.selectors.at(-1), { sha: "abc12345abc", ref: "main" });
      assert.deepEqual(yield* wakes, ["2 workflow runs for abc12345 in acme/app: passed"]);
    }),
  );

  it.effect("ends when the thread is settled, also during a read, and can start again", () =>
    Effect.gen(function* () {
      const { engine, host, service, threadId, wakes } = yield* setup("settle");
      yield* service.watch({ threadId, target: { url: pipelineUrl } });
      const command = (type: "thread.settle" | "thread.unsettle") =>
        engine
          .dispatch(
            type === "thread.settle"
              ? { type, commandId: CommandId.make("settle-settle"), threadId }
              : { type, commandId: CommandId.make("settle-unsettle"), threadId, reason: "user" },
          )
          .pipe(Effect.orDie);
      host.read = command("thread.settle").pipe(
        Effect.as({ ...running, failed: [job("plan", "failed")] }),
      );
      yield* service.sweep;
      assert.deepEqual(yield* wakes, []);
      host.read = Effect.succeed(running);
      const refused = yield* Effect.exit(service.watch({ threadId, target: { url: pipelineUrl } }));
      assert.isTrue(Exit.isFailure(refused));
      const reads = host.selectors.length;
      yield* Effect.repeat(service.sweep, { times: 3 });
      assert.equal(host.selectors.length, reads);

      yield* command("thread.unsettle");
      const again = yield* service.watch({ threadId, target: { url: pipelineUrl } });
      assert.isFalse(again.wasWatching);
      yield* service.sweep;
      assert.equal(host.selectors.length, reads + 2);
    }),
  );

  it.effect("keeps every watch that starts at the same time", () =>
    Effect.gen(function* () {
      const { engine, service, threadId } = yield* setup("together");
      yield* Effect.forEach(
        ["abc", "def", "123"],
        (sha) =>
          service.watch({
            threadId,
            target: { host: "gitlab.example.com", repository: `acme/${sha}`, sha, ref: "main" },
          }),
        { concurrency: "unbounded" },
      );
      yield* service.sweep;
      const { thread } = yield* engine.getThreadRecords(threadId, []);
      assert.equal(thread.pipelineWatches?.length, 3);
      assert.deepEqual(yield* service.unwatch({ threadId }), { stopped: 3 });
    }),
  );

  it.effect("tells no failure twice across a restart", () =>
    Effect.gen(function* () {
      const { engine, host, restart, service, threadId, wakes } = yield* setup("restart");
      yield* service.watch({ threadId, target: { url: pipelineUrl } });
      const failed = { ...running, failed: [job("plan", "failed")] };
      host.read = Effect.succeed(failed);
      yield* service.sweep;
      const failure = "Pipeline #7 in acme/infra: a job failed, others still run";
      assert.deepEqual(yield* wakes, [failure]);

      // The thread keeps what the agent was told and how many wakes went out.
      const after = yield* restart();
      yield* after.sweep;
      assert.deepEqual(yield* wakes, [failure]);
      host.read = Effect.succeed({ ...failed, active: [], status: "failed" });
      yield* after.sweep;
      yield* after.sweep;
      assert.sameMembers(yield* wakes, [failure, "Pipeline #7 in acme/infra: failed"]);
      const { thread } = yield* engine.getThreadRecords(threadId, []);
      assert.deepEqual(thread.pipelineWatches, []);
    }),
  );

  it.effect("waits out a rate limit, gives up on other failures, and stops when asked", () =>
    Effect.gen(function* () {
      const { host, service, threadId, wakes } = yield* setup("errors");
      yield* service.watch({ threadId, target: { url: pipelineUrl } });
      const failing = (reason: "rate-limited" | "failed") =>
        Effect.fail(
          new PullRequestOperationError({
            operation: "pipeline",
            detail: "No answer.",
            cause: new PullRequestProviderError({
              provider: SourceControlProviderKind.make("gitlab"),
              operation: "getPipeline",
              reason,
              detail: "No answer.",
            }),
          }),
        );
      host.read = failing("rate-limited");
      yield* Effect.repeat(service.sweep, { times: 30 });
      assert.deepEqual(yield* wakes, []);
      host.read = failing("failed");
      yield* Effect.repeat(service.sweep, { times: 30 });
      assert.deepEqual(yield* wakes, ["Pipeline #7 in acme/infra: could not be read"]);

      host.read = Effect.succeed(running);
      yield* service.watch({ threadId, target: { url: pipelineUrl } });
      assert.deepEqual(yield* service.unwatch({ threadId }), { stopped: 1 });
      host.read = Effect.succeed({ ...running, active: [], status: "success" });
      yield* Effect.repeat(service.sweep, { times: 3 });
      yield* TestClock.adjust("1 minute");
      assert.equal((yield* wakes).length, 1);
    }),
  );
});
