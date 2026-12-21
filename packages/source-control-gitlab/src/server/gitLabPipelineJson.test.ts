import { assert, it } from "@effect/vitest";
import * as Result from "effect/Result";

import { decodePipelineJson } from "./gitLabPipelineJson.ts";

const job = (name: string, status: string, overrides: Record<string, unknown> = {}) => ({
  name,
  status,
  allowFailure: false,
  webPath: `/acme/infra/-/jobs/${name}`,
  stage: { name: "apply" },
  downstreamPipeline: null,
  ...overrides,
});
const jobs = (active: Array<unknown>, failed: Array<unknown>, manual: Array<unknown>) => ({
  active: { nodes: active },
  failed: { nodes: failed },
  manual: { nodes: manual },
  passed: { count: 1 },
});
const read = (pipeline: Record<string, unknown>) => {
  const decoded = decodePipelineJson(
    JSON.stringify({
      data: {
        project: {
          pipeline: {
            id: "gid://gitlab/Ci::Pipeline/7",
            status: "RUNNING",
            path: "/acme/infra/-/pipelines/7",
            ref: "main",
            sha: "abc",
            ...pipeline,
          },
        },
      },
    }),
    "https://gitlab.example.com",
  );
  return Result.getOrThrow(decoded)!;
};

it("reads a parent held open by a child that waits on a manual job as idle", () => {
  const trigger = job("child", "RUNNING", {
    webPath: null,
    downstreamPipeline: { id: "gid://gitlab/Ci::Pipeline/8" },
  });
  const pipeline = read({
    ...jobs([trigger], [], []),
    bridges: { nodes: [{ downstreamPipeline: jobs([], [], [job("apply-prod", "MANUAL")]) }] },
  });
  assert.equal(pipeline.status, "running");
  assert.deepEqual(pipeline.active, []);
  assert.deepEqual(
    pipeline.manual.map(({ name, url }) => [name, url]),
    [["apply-prod", "https://gitlab.example.com/acme/infra/-/jobs/apply-prod"]],
  );
  assert.equal(pipeline.passed, 2);
});

it("counts a trigger job without a child yet as active, and skips allowed failures", () => {
  const pipeline = read({
    ...jobs(
      [job("child", "PENDING")],
      [job("lint", "FAILED", { allowFailure: true }), job("plan", "FAILED")],
      [],
    ),
    bridges: { nodes: [{ downstreamPipeline: null }] },
  });
  assert.deepEqual(
    pipeline.active.map(({ name }) => name),
    ["child"],
  );
  assert.deepEqual(
    pipeline.failed.map(({ name }) => name),
    ["plan"],
  );
});
