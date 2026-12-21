import type {
  OrchestrationV2Notification,
  ProjectId,
  ThreadId,
  ThreadPipelineWatch,
} from "@t3tools/contracts";
import type {
  ProviderPipeline,
  ProviderPipelineJob,
} from "@t3tools/source-control-core/server/PullRequestProvider";

/** Between stages no job is active for a moment, so one idle read is not the end. */
const IDLE_READS = 2;
/** A host can take a while to create the pipeline of a commit that just merged. */
const NO_PIPELINE_MS = 10 * 60_000;
const MAX_WATCH_MS = 24 * 60 * 60_000;
const READ_FAILURE_LIMIT = 20;
const LISTED_JOBS = 20;
const ENDED_STATUSES = new Set(["success", "failed", "canceled", "skipped", "manual"]);

/** A watch as its thread stores it, with the read counters that only live in memory. */
export interface PipelineWatch extends ThreadPipelineWatch {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  /** Reads in a row that found nothing running. */
  readonly idleReads: number;
  /** Reads in a row that failed. */
  readonly readFailures: number;
}

export interface PipelineWake {
  readonly text: string;
  readonly notification: OrchestrationV2Notification;
}

export interface PipelineWatchReport {
  /** Null ends the watch. */
  readonly next: PipelineWatch | null;
  readonly wake: PipelineWake | null;
}

const jobKey = (job: ProviderPipelineJob) => job.url ?? `${job.stage}/${job.name}`;

function jobLines(title: string, jobs: ReadonlyArray<ProviderPipelineJob>): Array<string> {
  if (jobs.length === 0) return [];
  return [
    `- ${title}:`,
    ...jobs
      .slice(0, LISTED_JOBS)
      .map(
        (job) =>
          `  - ${job.stage === null ? "" : `${job.stage} / `}${job.name}${job.status === "canceled" ? " (canceled)" : ""}${job.url === null ? "" : ` ${job.url}`}`,
      ),
    ...(jobs.length > LISTED_JOBS ? [`  - and ${jobs.length - LISTED_JOBS} more`] : []),
  ];
}

const nameOf = (watch: Omit<ThreadPipelineWatch, "description">) =>
  `${
    watch.title ??
    (watch.pipelineId === null
      ? `pipeline for ${watch.commit?.sha.slice(0, 8)} on ${watch.commit?.ref}`
      : `pipeline #${watch.pipelineId}`)
  } in ${watch.repository}`;

const capitalized = (text: string) => `${text.charAt(0).toUpperCase()}${text.slice(1)}`;

/** What the thread itself keeps of a watch. */
export const threadPipelineWatch = ({
  threadId: _threadId,
  projectId: _projectId,
  idleReads: _idleReads,
  readFailures: _readFailures,
  ...watch
}: PipelineWatch): ThreadPipelineWatch => ({
  ...watch,
  description: `Watching ${nameOf(watch)}`,
});

function wakeOf(
  watch: PipelineWatch,
  input: {
    readonly what: string;
    readonly outcome: OrchestrationV2Notification["outcome"];
    readonly url?: string | null;
    readonly lines?: ReadonlyArray<string>;
    readonly closing: string;
  },
): PipelineWake {
  return {
    text: [
      `${capitalized(nameOf(watch))}${input.url == null ? "" : ` (${input.url})`}: ${input.what}.`,
      ...(input.lines ?? []),
      "",
      input.closing,
    ].join("\n"),
    notification: {
      source: { kind: "monitor" },
      outcome: input.outcome,
      summary: `${capitalized(nameOf(watch))}: ${input.what}`,
    },
  };
}

const ENDED = "The watch has ended.";

export function evaluatePipelineWatch(
  watch: PipelineWatch,
  pipeline: ProviderPipeline | null,
  now: number,
): PipelineWatchReport {
  if (pipeline === null) {
    return now - Date.parse(watch.startedAt) < NO_PIPELINE_MS
      ? { next: { ...watch, readFailures: 0 }, wake: null }
      : {
          next: null,
          wake: wakeOf(watch, {
            what: "not found",
            outcome: "failed",
            closing: `T3 Code found no such pipeline within ${NO_PIPELINE_MS / 60_000} minutes, so the watch has ended. Check the project, commit and branch. On GitHub a commit's runs are the ones its push started; watch any other run by its URL.`,
          }),
        };
  }
  const found = {
    ...watch,
    pipelineId: pipeline.id ?? watch.pipelineId,
    title: pipeline.title,
    url: pipeline.url,
    readFailures: 0,
  };
  const { active, failed, manual, passed, url } = pipeline;
  const failedLines = jobLines("Failed", failed);

  // Jobs that were just created are in none of the lists, so the status has to say it ended. Only
  // manual jobs hold a pipeline open: a parent still says it runs while its child waits on them.
  if (active.length > 0 || (manual.length === 0 && !ENDED_STATUSES.has(pipeline.status))) {
    if (now - Date.parse(watch.startedAt) >= MAX_WATCH_MS) {
      return {
        next: null,
        wake: wakeOf(found, {
          what: "still running after 24 hours",
          outcome: "updated",
          url,
          lines: [...failedLines, ...jobLines("Not finished", active)],
          closing: `${ENDED} Call watch_pipeline to keep waiting.`,
        }),
      };
    }
    const next = { ...found, idleReads: 0, failedJobs: failed.map(jobKey) };
    const fresh = failed.filter((job) => !watch.failedJobs.includes(jobKey(job)));
    if (fresh.length === 0) return { next, wake: null };
    const canceled = fresh.every((job) => job.status === "canceled");
    return {
      next,
      wake: wakeOf(found, {
        what: `${fresh.length === 1 ? "a job" : `${fresh.length} jobs`} ${
          canceled ? `${fresh.length === 1 ? "was" : "were"} canceled` : "failed"
        }, others still run`,
        outcome: "failed",
        url,
        lines: failedLines,
        closing:
          "T3 Code still watches this pipeline and wakes you when it stops. Do not call watch_pipeline again.",
      }),
    };
  }

  const idleReads = watch.idleReads + 1;
  if (idleReads < IDLE_READS) return { next: { ...found, idleReads }, wake: null };

  const manualLines = jobLines(
    pipeline.status === "success"
      ? "Manual jobs not started"
      : "Waiting for someone to start or approve",
    manual,
  );
  const passedLine = `- ${passed} ${passed === 1 ? "job" : "jobs"} passed.`;
  if (failed.length > 0 || pipeline.status === "failed" || pipeline.status === "canceled") {
    const canceled =
      pipeline.status === "canceled" || !failed.some((job) => job.status !== "canceled");
    return {
      next: null,
      wake: wakeOf(found, {
        what: canceled && pipeline.status !== "failed" ? "canceled" : "failed",
        outcome: "failed",
        url,
        lines: [...failedLines, ...manualLines, passedLine],
        closing: `${ENDED} If you retry a job, call watch_pipeline again.`,
      }),
    };
  }
  const waiting = manual.length > 0 && pipeline.status !== "success";
  return {
    next: null,
    wake: wakeOf(found, {
      what: waiting
        ? "waiting for a manual job or approval"
        : pipeline.status === "skipped"
          ? "skipped"
          : "passed",
      outcome: waiting ? "updated" : "completed",
      url,
      lines: [passedLine, ...manualLines],
      closing: waiting
        ? `${ENDED} This is not approval to start or approve those jobs. Once someone does, call watch_pipeline again to follow it.`
        : ENDED,
    }),
  };
}

export function failedPipelineRead(watch: PipelineWatch, detail: string): PipelineWatchReport {
  const readFailures = watch.readFailures + 1;
  if (readFailures < READ_FAILURE_LIMIT) return { next: { ...watch, readFailures }, wake: null };
  return {
    next: null,
    wake: wakeOf(watch, {
      what: "could not be read",
      outcome: "failed",
      closing: `T3 Code failed to read it ${READ_FAILURE_LIMIT} times in a row, so the watch has ended: ${detail}`,
    }),
  };
}
