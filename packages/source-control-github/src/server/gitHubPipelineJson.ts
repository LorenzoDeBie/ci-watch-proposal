import type {
  ProviderPipeline,
  ProviderPipelineJob,
} from "@t3tools/source-control-core/server/PullRequestProvider";

import type {
  CommitWorkflowRuns,
  WorkflowRunByUrl,
  WorkflowRunSuite,
} from "./pipelines.graphql.ts";

/**
 * A commit's own runs are the ones its push started. Schedules, comments, `workflow_run` and
 * GitHub's `dynamic` runs land on the newest commit of the default branch whatever set them off,
 * so they would keep a watch of that commit open for good. An agent watches those by URL.
 */
const COMMIT_EVENT = "push";
const PASSED = new Set(["SUCCESS", "NEUTRAL"]);
const FULL_REF = /^refs\/(?:heads|tags)\//u;

const conclusionStatus = (conclusion: string | null) =>
  conclusion === "CANCELLED" ? "canceled" : (conclusion ?? "unknown").toLowerCase();

interface Run {
  readonly suite: WorkflowRunSuite;
  readonly run: NonNullable<WorkflowRunSuite["workflowRun"]>;
}

const runTitle = ({ run }: Run) => `${run.workflow.name} run #${run.runNumber}`;

function pipelineOf(
  runs: ReadonlyArray<Run>,
  input: {
    readonly id: number | null;
    readonly title: string;
    readonly url: string | null;
    readonly ref: string | null;
    readonly sha: string | null;
  },
): ProviderPipeline {
  const active: Array<ProviderPipelineJob> = [];
  const failed: Array<ProviderPipelineJob> = [];
  const manual: Array<ProviderPipelineJob> = [];
  let passed = 0;
  let skipped = 0;
  for (const { suite, run } of runs) {
    const stage = runs.length > 1 ? run.workflow.name : null;
    let open = false;
    const failedBefore = failed.length;
    for (const check of suite.checkRuns?.nodes ?? []) {
      if (check === null) continue;
      const finished = check.status === "COMPLETED";
      const job = {
        name: check.name,
        stage,
        status: finished ? conclusionStatus(check.conclusion) : check.status.toLowerCase(),
        url: check.detailsUrl,
      };
      if (check.status === "WAITING") manual.push(job);
      else if (!finished) active.push(job);
      else if (check.conclusion !== null && PASSED.has(check.conclusion)) passed++;
      else if (check.conclusion === "SKIPPED") skipped++;
      else failed.push(job);
      open ||= !finished;
    }
    // A run that is queued, or between jobs, has no open job to show for it.
    if (suite.status !== "COMPLETED" && !open) {
      const job = {
        name: run.workflow.name,
        stage: null,
        status: suite.status.toLowerCase(),
        url: run.url,
      };
      (suite.status === "WAITING" ? manual : active).push(job);
    }
    // A run can fail or be canceled before any job starts, such as on a broken workflow file.
    const { conclusion } = suite;
    if (
      suite.status === "COMPLETED" &&
      conclusion !== null &&
      !PASSED.has(conclusion) &&
      conclusion !== "SKIPPED" &&
      failed.length === failedBefore
    ) {
      failed.push({
        name: run.workflow.name,
        stage: null,
        status: conclusionStatus(conclusion),
        url: run.url,
      });
    }
  }
  const status =
    active.length > 0
      ? "running"
      : failed.some((job) => job.status !== "canceled")
        ? "failed"
        : failed.length > 0
          ? "canceled"
          : manual.length > 0
            ? "manual"
            : passed === 0 && skipped > 0
              ? "skipped"
              : "success";
  return { ...input, status, active, failed, manual, passed };
}

/** Null when the URL is not a workflow run this account can see. */
export function toWorkflowRunPipeline(result: WorkflowRunByUrl.Result): ProviderPipeline | null {
  const resource = result.resource;
  if (resource?.__typename !== "WorkflowRun") return null;
  const { checkSuite: suite } = resource;
  const run = suite.workflowRun;
  if (run === null) return null;
  return pipelineOf([{ suite, run }], {
    id: Number(/\/actions\/runs\/(\d+)/u.exec(run.url)?.[1] ?? Number.NaN) || null,
    title: runTitle({ suite, run }),
    url: run.url,
    ref: suite.branch?.name ?? null,
    sha: suite.commit.oid,
  });
}

/**
 * Every workflow run a push of `sha` to `ref` started, as one pipeline. Null while there is none:
 * GitHub can take a moment to start them.
 */
export function toCommitPipeline(
  result: CommitWorkflowRuns.Result,
  input: { readonly sha: string; readonly ref: string; readonly commitUrl: string },
): ProviderPipeline | null {
  const commit = result.repository?.object;
  if (commit?.__typename !== "Commit") return null;
  const ref = input.ref.replace(FULL_REF, "");
  const runs = (commit.checkSuites?.nodes ?? []).flatMap((suite) =>
    suite?.workflowRun?.event === COMMIT_EVENT &&
    (suite.branch === null || suite.branch.name === ref)
      ? [{ suite, run: suite.workflowRun }]
      : [],
  );
  const [only] = runs;
  if (only === undefined) return null;
  return pipelineOf(runs, {
    // A later workflow can still join the commit, so no single run answers for it.
    id: null,
    title:
      runs.length === 1
        ? runTitle(only)
        : `${runs.length} workflow runs for ${input.sha.slice(0, 8)}`,
    url: runs.length === 1 ? only.run.url : `${input.commitUrl}/checks`,
    ref: input.ref,
    sha: input.sha,
  });
}
