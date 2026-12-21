import { describe, expect, it } from "vite-plus/test";

import { toCommitPipeline, toWorkflowRunPipeline } from "./gitHubPipelineJson.ts";
import type { CommitWorkflowRuns, WorkflowRunSuite } from "./pipelines.graphql.ts";

const sha = "0123456789abcdef0123456789abcdef01234567";
const repo = "https://github.com/acme/app";

type Check = NonNullable<NonNullable<WorkflowRunSuite["checkRuns"]>["nodes"]>[number];
const check = (
  name: string,
  status: NonNullable<Check>["status"],
  conclusion: NonNullable<Check>["conclusion"] = null,
): Check => ({ name, status, conclusion, detailsUrl: `${repo}/actions/runs/1/job/${name}` });

const suite = (input: {
  readonly workflow: string;
  readonly runNumber?: number;
  readonly event?: string;
  readonly branch?: string | null;
  readonly status?: WorkflowRunSuite["status"];
  readonly checks?: ReadonlyArray<Check>;
}): WorkflowRunSuite => ({
  status: input.status ?? "COMPLETED",
  conclusion: null,
  branch: input.branch === null ? null : { name: input.branch ?? "main" },
  commit: { oid: sha },
  workflowRun: {
    runNumber: input.runNumber ?? 1,
    event: input.event ?? "push",
    url: `${repo}/actions/runs/${100 + (input.runNumber ?? 1)}`,
    workflow: { name: input.workflow },
  },
  checkRuns: { nodes: [...(input.checks ?? [])] },
});

const commit = (suites: ReadonlyArray<WorkflowRunSuite | null>): CommitWorkflowRuns.Result => ({
  repository: { object: { __typename: "Commit", checkSuites: { nodes: [...suites] } } },
});
const read = (suites: ReadonlyArray<WorkflowRunSuite | null>) =>
  toCommitPipeline(commit(suites), { sha, ref: "main", commitUrl: `${repo}/commit/${sha}` });

describe("GitHub workflow run pipelines", () => {
  it("reads one run by URL with its jobs", () => {
    const run = suite({
      workflow: "CI",
      runNumber: 42,
      status: "IN_PROGRESS",
      checks: [
        check("lint", "COMPLETED", "SUCCESS"),
        check("test", "IN_PROGRESS"),
        check("e2e", "COMPLETED", "FAILURE"),
      ],
    });
    expect(
      toWorkflowRunPipeline({ resource: { __typename: "WorkflowRun", checkSuite: run } }),
    ).toEqual({
      id: 142,
      title: "CI run #42",
      url: `${repo}/actions/runs/142`,
      ref: "main",
      sha,
      status: "running",
      active: [{ name: "test", stage: null, status: "in_progress", url: expect.any(String) }],
      failed: [{ name: "e2e", stage: null, status: "failure", url: expect.any(String) }],
      manual: [],
      passed: 1,
    });
    // Run IDs have outgrown 32 bits.
    const big = {
      ...run,
      workflowRun: { ...run.workflowRun!, url: `${repo}/actions/runs/50825938185` },
    };
    expect(
      toWorkflowRunPipeline({ resource: { __typename: "WorkflowRun", checkSuite: big } })?.id,
    ).toBe(50825938185);
    expect(toWorkflowRunPipeline({ resource: { __typename: "Commit" } })).toBeNull();
    expect(toWorkflowRunPipeline({ resource: null })).toBeNull();
  });

  it("follows only the runs a push of the commit to the ref started", () => {
    const pipeline = read([
      // Another app's suite never runs anything.
      { ...suite({ workflow: "x", status: "QUEUED" }), workflowRun: null },
      suite({ workflow: "Nightly", event: "schedule", status: "IN_PROGRESS" }),
      suite({ workflow: "Triage", event: "issue_comment", status: "QUEUED" }),
      suite({ workflow: "Coverage", event: "workflow_run", status: "QUEUED" }),
      suite({ workflow: "Feature CI", branch: "feature", status: "QUEUED" }),
      null,
      suite({ workflow: "CI", runNumber: 7, checks: [check("test", "COMPLETED", "SUCCESS")] }),
    ]);
    expect(pipeline).toMatchObject({
      id: null,
      title: "CI run #7",
      url: `${repo}/actions/runs/107`,
      status: "success",
      active: [],
      passed: 1,
    });
    expect(read([suite({ workflow: "Nightly", event: "schedule" })])).toBeNull();
    expect(read([])).toBeNull();
  });

  it("names several runs by the commit and links to its checks", () => {
    const pipeline = read([
      suite({ workflow: "CI", checks: [check("test", "COMPLETED", "SUCCESS")] }),
      suite({ workflow: "Deploy", runNumber: 2, status: "QUEUED" }),
    ]);
    expect(pipeline).toMatchObject({
      title: "2 workflow runs for 01234567",
      url: `${repo}/commit/${sha}/checks`,
      status: "running",
      // A queued run has no jobs yet, so the run itself stands for them.
      active: [{ name: "Deploy", stage: null, status: "queued", url: `${repo}/actions/runs/102` }],
    });
  });

  it("reads a job that waits for approval as one a person has to act on", () => {
    const pipeline = read([
      suite({
        workflow: "Release",
        status: "WAITING",
        checks: [check("build", "COMPLETED", "SUCCESS"), check("deploy", "WAITING")],
      }),
    ]);
    expect(pipeline).toMatchObject({
      status: "manual",
      active: [],
      manual: [{ name: "deploy", status: "waiting" }],
      passed: 1,
    });
  });

  it("reads a full ref name as the branch", () => {
    const runs = commit([suite({ workflow: "CI" })]);
    const commitUrl = `${repo}/commit/${sha}`;
    expect(toCommitPipeline(runs, { sha, ref: "refs/heads/main", commitUrl })).not.toBeNull();
    expect(toCommitPipeline(runs, { sha, ref: "release", commitUrl })).toBeNull();
  });

  it("fails a run that ends before any job starts", () => {
    const broken = { ...suite({ workflow: "CI" }), conclusion: "STARTUP_FAILURE" as const };
    expect(read([broken])).toMatchObject({
      status: "failed",
      failed: [{ name: "CI", status: "startup_failure", url: `${repo}/actions/runs/101` }],
    });
    const queued = { ...suite({ workflow: "CI" }), conclusion: "CANCELLED" as const };
    expect(read([queued])).toMatchObject({ status: "canceled" });
    // A failed job already says why; the run's own conclusion adds nothing.
    const failing = {
      ...suite({ workflow: "CI", checks: [check("t", "COMPLETED", "FAILURE")] }),
      conclusion: "FAILURE" as const,
    };
    expect(read([failing])?.failed).toHaveLength(1);
  });

  it("tells canceled and skipped runs from failed ones", () => {
    const canceled = read([
      suite({ workflow: "CI", checks: [check("test", "COMPLETED", "CANCELLED")] }),
    ]);
    expect(canceled).toMatchObject({ status: "canceled", failed: [{ status: "canceled" }] });
    const skipped = read([suite({ workflow: "CI", checks: [check("t", "COMPLETED", "SKIPPED")] })]);
    expect(skipped).toMatchObject({ status: "skipped", failed: [], passed: 0 });
    const failed = read([
      suite({
        workflow: "CI",
        checks: [check("a", "COMPLETED", "CANCELLED"), check("b", "COMPLETED", "TIMED_OUT")],
      }),
    ]);
    expect(failed).toMatchObject({ status: "failed" });
  });
});
