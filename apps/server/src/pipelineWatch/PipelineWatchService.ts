import {
  CommandId,
  MessageId,
  type ProjectId,
  type SourceControlProviderKind,
  type ThreadId,
  type ThreadPipelineWatch,
} from "@t3tools/contracts";
import { PullRequestProviderError } from "@t3tools/source-control-core/server/PullRequestProvider";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import { forkParked } from "../serverActivation.ts";
import { sourceControlDefinitions } from "../sourceControl/sourceControlDefinitions.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import {
  evaluatePipelineWatch,
  failedPipelineRead,
  type PipelineWatch,
  type PipelineWatchReport,
  threadPipelineWatch,
} from "./pipelineWatch.ts";

const POLL_INTERVAL = "30 seconds";
const READS_IN_FLIGHT = 4;

const isProviderError = Schema.is(PullRequestProviderError);

export class PipelineWatchError extends Schema.TaggedError<PipelineWatchError>()(
  "PipelineWatchError",
  { detail: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return this.detail;
  }
}

export interface PipelineTarget {
  readonly url?: string | undefined;
  readonly repository?: string | undefined;
  readonly host?: string | undefined;
  readonly sha?: string | undefined;
  readonly ref?: string | undefined;
}

export interface PipelineWatchState {
  readonly watching: boolean;
  readonly wasWatching: boolean;
  readonly host: string;
  readonly repository: string;
  readonly pipelineId: number | null;
  readonly url: string | null;
  readonly status: string | null;
}

export class PipelineWatchService extends Context.Service<
  PipelineWatchService,
  {
    readonly watch: (input: {
      readonly threadId: ThreadId;
      readonly target: PipelineTarget;
    }) => Effect.Effect<PipelineWatchState, PipelineWatchError>;
    /** Ends one watch of the thread, or all of them without a target. */
    readonly unwatch: (input: {
      readonly threadId: ThreadId;
      readonly url?: string | undefined;
    }) => Effect.Effect<{ readonly stopped: number }, PipelineWatchError>;
    readonly sweep: Effect.Effect<void>;
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
  }
>()("t3/pipelineWatch/PipelineWatchService") {}

const NOT_A_PIPELINE_URL =
  "This is not a pipeline URL. GitLab: https://<host>/<group>/<project>/-/pipelines/<id>. GitHub: https://<host>/<owner>/<repo>/actions/runs/<id>.";

/** `kind` lets a known project's host vouch for a URL off the host's public domain. */
const parsePipelineUrl = (raw: string, kind?: SourceControlProviderKind) => {
  const link = sourceControlDefinitions.parsePipelineUrl(raw, kind)?.link;
  return link === undefined
    ? null
    : { host: link.authority ?? link.host, repository: link.repository, id: link.id };
};

const failWith = (detail: string) => (cause: unknown) => new PipelineWatchError({ detail, cause });

const isRateLimited = (error: PullRequestService.PullRequestError) =>
  error._tag === "PullRequestOperationError" &&
  isProviderError(error.cause) &&
  error.cause.reason === "rate-limited";

/** @public */
export const makeWithSource = Effect.fn("PipelineWatchService.makeWithSource")(function* (
  pullRequests: Pick<
    PullRequestService.PullRequestService["Service"],
    "addressedProject" | "pipeline" | "withSharedProjectReads"
  >,
) {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const random = yield* SecureRandom.SecureRandom;
  // The thread stores each watch. What reads found in a row only matters until the next restart,
  // so it stays here: a restart reads a pipeline twice more before it can end the watch.
  const reads = new Map<string, Pick<PipelineWatch, "idleReads" | "readFailures">>();

  const withReads = (
    thread: { readonly id: ThreadId; readonly projectId: ProjectId },
    watch: ThreadPipelineWatch,
  ): PipelineWatch => ({
    ...watch,
    threadId: thread.id,
    projectId: thread.projectId,
    ...(reads.get(watch.id) ?? { idleReads: 0, readFailures: 0 }),
  });

  const sync = Effect.fn("PipelineWatchService.sync")(function* (
    watch: PipelineWatch,
    change: "add" | "update" | "remove",
  ) {
    if (change === "remove") reads.delete(watch.id);
    yield* engine.dispatch({
      type: "thread.pipeline-watch.sync",
      commandId: CommandId.make(`server:pipeline-watch:${yield* random.uuidV4()}`),
      threadId: watch.threadId,
      change,
      watch: threadPipelineWatch(watch),
    });
  });

  // Stop, settling and archiving clear this list, so it says which watches are still on.
  const watchesOf = Effect.fn("PipelineWatchService.watchesOf")(function* (threadId: ThreadId) {
    const { thread } = yield* engine.getThreadRecords(threadId, []);
    return (thread.pipelineWatches ?? []).map((watch) => withReads(thread, watch));
  });

  const activeThread = (threadId: ThreadId) =>
    engine
      .getThreadShell(threadId)
      .pipe(
        Effect.map((thread) =>
          thread === null ||
          thread.deletedAt !== null ||
          thread.archivedAt !== null ||
          thread.handoff?.state === "departed"
            ? null
            : thread,
        ),
      );

  const watch: PipelineWatchService["Service"]["watch"] = Effect.fn("PipelineWatchService.watch")(
    function* ({ threadId, target }) {
      const thread = yield* activeThread(threadId).pipe(
        Effect.mapError(failWith("Could not read this thread.")),
      );
      if (thread === null) {
        return yield* new PipelineWatchError({ detail: `Thread ${threadId} was not found.` });
      }
      if (thread.lineage.relationshipToParent === "subagent") {
        return yield* new PipelineWatchError({
          detail:
            "This thread is a subagent, so it cannot watch pipelines. Report back to its parent.",
        });
      }
      const projectIdentity = pullRequests.addressedProject(thread.projectId).pipe(
        Effect.map((project) => project?.repositoryIdentity ?? null),
        Effect.mapError(failWith("Could not read this thread's project.")),
      );
      let named = target.url === undefined ? null : parsePipelineUrl(target.url);
      const identity = named === null ? yield* projectIdentity : null;
      if (target.url !== undefined && named === null && identity?.provider != null) {
        named = parsePipelineUrl(target.url, identity.provider);
      }
      if (target.url !== undefined && named === null) {
        return yield* new PipelineWatchError({ detail: NOT_A_PIPELINE_URL });
      }
      const host =
        named?.host ??
        target.host?.toLowerCase() ??
        (identity?.provider == null
          ? null
          : sourceControlDefinitions.changeRequestHost(identity, identity.provider));
      const repository =
        named?.repository ??
        target.repository ??
        (identity == null ? null : sourceControlDefinitions.repositorySelector(identity));
      const commit =
        target.sha === undefined || target.ref === undefined
          ? null
          : { sha: target.sha, ref: target.ref };
      if (host == null || repository == null || (named === null && commit === null)) {
        return yield* new PipelineWatchError({
          detail:
            "Pass the pipeline's url, or sha and ref (the full commit SHA and its branch), with repository when it is not this project's.",
        });
      }
      const pipeline = yield* pullRequests
        .pipeline({
          projectId: thread.projectId,
          host,
          repository,
          pipeline: named === null ? commit! : { id: named.id },
        })
        .pipe(Effect.mapError((cause) => new PipelineWatchError({ detail: cause.message, cause })));
      if (named !== null && pipeline === null) {
        return yield* new PipelineWatchError({
          detail: `${repository} has no pipeline or run ${named.id}, or this account cannot see it.`,
        });
      }
      const pipelineId = pipeline?.id ?? null;
      const state = {
        watching: true,
        host,
        repository,
        pipelineId,
        url: pipeline?.url ?? null,
        status: pipeline?.status ?? null,
      };
      return yield* Effect.gen(function* () {
        const existing = (yield* watchesOf(threadId)).some(
          (other) =>
            other.host === host &&
            other.repository.toLowerCase() === repository.toLowerCase() &&
            (pipelineId === null
              ? other.commit?.sha === commit?.sha && other.commit?.ref === commit?.ref
              : other.pipelineId === pipelineId),
        );
        if (existing) return { ...state, wasWatching: true };
        yield* sync(
          {
            id: yield* random.uuidV4(),
            description: "",
            threadId,
            projectId: thread.projectId,
            host,
            repository,
            pipelineId,
            ...(pipeline === null ? {} : { title: pipeline.title }),
            url: pipeline?.url ?? null,
            commit,
            startedAt: DateTime.formatIso(yield* DateTime.now),
            failedJobs: [],
            wakes: 0,
            idleReads: 0,
            readFailures: 0,
          },
          "add",
        );
        return { ...state, wasWatching: false };
      }).pipe(Effect.mapError(failWith("Could not save the pipeline watch.")));
    },
  );

  const unwatch: PipelineWatchService["Service"]["unwatch"] = Effect.fn(
    "PipelineWatchService.unwatch",
  )(function* ({ threadId, url }) {
    const named = url === undefined ? null : parsePipelineUrl(url);
    return yield* Effect.gen(function* () {
      const mine = (yield* watchesOf(threadId)).filter(
        (other) =>
          url === undefined ||
          other.url === url ||
          (named !== null && other.host === named.host && other.pipelineId === named.id),
      );
      yield* Effect.forEach(mine, (watch) => sync(watch, "remove"), { discard: true });
      return { stopped: mine.length };
    }).pipe(Effect.mapError(failWith("Could not stop the pipeline watch.")));
  });

  const apply = Effect.fn("PipelineWatchService.apply")(function* (
    current: PipelineWatch,
    { next, wake }: PipelineWatchReport,
  ) {
    // An unwatch, Stop, settle or archive during the host read wins.
    if (!(yield* watchesOf(current.threadId)).some(({ id }) => id === current.id)) {
      reads.delete(current.id);
      return;
    }
    if (wake !== null) {
      // The count is saved with the watch, so a wake sent again after a crash is a replay.
      const key = `pipeline-watch:${current.id}:${current.wakes}`;
      yield* engine.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`server:${key}`),
        threadId: current.threadId,
        messageId: MessageId.make(`message:${key}`),
        text: wake.text,
        notification: wake.notification,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      });
    }
    if (next === null) return yield* sync(current, "remove");
    const updated = { ...next, wakes: current.wakes + (wake === null ? 0 : 1) };
    reads.set(current.id, { idleReads: updated.idleReads, readFailures: updated.readFailures });
    // The thread changes only when what it shows or what the agent was told does.
    const changed =
      updated.wakes !== current.wakes ||
      updated.pipelineId !== current.pipelineId ||
      updated.title !== current.title ||
      updated.url !== current.url ||
      updated.failedJobs.join("\n") !== current.failedJobs.join("\n");
    if (changed) yield* sync(updated, "update");
  });

  const check = Effect.fn("PipelineWatchService.check")(function* (
    watches: readonly [PipelineWatch, ...Array<PipelineWatch>],
  ) {
    const [first] = watches;
    const read = yield* Effect.exit(
      pullRequests.pipeline({
        projectId: first.projectId,
        host: first.host,
        repository: first.repository,
        pipeline: first.pipelineId === null ? first.commit! : { id: first.pipelineId },
      }),
    );
    const now = yield* Clock.currentTimeMillis;
    let report: (watch: PipelineWatch) => PipelineWatchReport;
    if (Exit.isSuccess(read)) {
      report = (watch) => evaluatePipelineWatch(watch, read.value, now);
    } else {
      const error = Option.getOrUndefined(Cause.findErrorOption(read.cause));
      if (error === undefined) return yield* Effect.failCause(read.cause);
      if (isRateLimited(error)) return;
      report = (watch) => failedPipelineRead(watch, error.message);
    }
    yield* Effect.forEach(
      watches,
      (watch) =>
        apply(watch, report(watch)).pipe(
          Effect.catchCauseIf(
            (cause) => !Cause.hasInterruptsOnly(cause),
            (cause) =>
              Effect.logWarning("pipeline watch update failed", {
                threadId: watch.threadId,
                cause,
              }),
          ),
        ),
      { discard: true },
    );
  });

  const sweep = Effect.gen(function* () {
    const groups = new Map<string, [PipelineWatch, ...Array<PipelineWatch>]>();
    const live = (yield* projections.getThreadsWithPipelineWatches()).flatMap((thread) =>
      thread.pipelineWatches.map((watch) => withReads(thread, watch)),
    );
    // Counters of watches that ended some other way, such as by Stop.
    const ids = new Set(live.map(({ id }) => id));
    for (const id of reads.keys()) if (!ids.has(id)) reads.delete(id);
    for (const watch of live) {
      // Threads that watch the same pipeline share its read; checkout access differs by project.
      const key = [
        watch.projectId,
        watch.host,
        watch.repository.toLowerCase(),
        watch.pipelineId ?? `${watch.commit?.sha} ${watch.commit?.ref}`,
      ].join(" ");
      const group = groups.get(key);
      if (group === undefined) groups.set(key, [watch]);
      else group.push(watch);
    }
    yield* Effect.forEach(groups.values(), check, {
      concurrency: READS_IN_FLIGHT,
      discard: true,
    });
  }).pipe(
    Effect.provideService(VcsProcess.Background, true),
    pullRequests.withSharedProjectReads,
    Effect.catchCause((cause) =>
      Cause.hasInterruptsOnly(cause)
        ? Effect.interrupt
        : Effect.logWarning("pipeline watch sweep failed", { cause }),
    ),
    Effect.withSpan("PipelineWatchService.sweep"),
  );

  const start = () =>
    forkParked(sweep.pipe(Effect.repeat(Schedule.spaced(POLL_INTERVAL)), Effect.asVoid));

  return PipelineWatchService.of({ watch, unwatch, sweep, start });
});

export const layer = Layer.effect(
  PipelineWatchService,
  Effect.flatMap(PullRequestService.PullRequestService, makeWithSource),
);
