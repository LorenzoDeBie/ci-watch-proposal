import type {
  ProviderPipeline,
  ProviderPipelineJob,
} from "@t3tools/source-control-core/server/PullRequestProvider";
import { decodeJsonResult } from "@t3tools/shared/schemaJson";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

// GitLab refuses a query above a complexity of 250. This one scores 219, so each added field counts.
const JOB_NODES = `nodes {
  name status allowFailure webPath stage { name } downstreamPipeline { id }
}`;
const PIPELINE_JOBS = `
  active: jobs(retried: false, first: 100, statuses: [
    PENDING, RUNNING, PREPARING, WAITING_FOR_RESOURCE, WAITING_FOR_CALLBACK, SCHEDULED, CANCELING
  ]) { ${JOB_NODES} }
  failed: jobs(retried: false, first: 100, statuses: [FAILED, CANCELED]) { ${JOB_NODES} }
  manual: jobs(retried: false, first: 100, statuses: [MANUAL]) { ${JOB_NODES} }
  passed: jobs(retried: false, statuses: [SUCCESS]) { count }`;

/** One read covers the pipeline and its child pipelines, however many jobs they have. */
export const PIPELINE_GRAPHQL_QUERY = `query($fullPath: ID!, $id: CiPipelineID) {
  project(fullPath: $fullPath) {
    pipeline(id: $id) {
      id status path ref sha ${PIPELINE_JOBS}
      bridges: jobs(jobKind: BRIDGE, retried: false, first: 100) {
        nodes { downstreamPipeline { ${PIPELINE_JOBS} } }
      }
    }
  }
}`;

export const PIPELINE_FOR_COMMIT_GRAPHQL_QUERY = `query($fullPath: ID!, $sha: String, $ref: String) {
  project(fullPath: $fullPath) {
    pipelines(sha: $sha, ref: $ref, first: 1) { nodes { id } }
  }
}`;

const PIPELINE_GID = "gid://gitlab/Ci::Pipeline/";
export const pipelineGid = (id: number) => `${PIPELINE_GID}${id}`;

const RawJobs = Schema.NullOr(
  Schema.Struct({
    nodes: Schema.Array(
      Schema.Struct({
        name: Schema.NullOr(Schema.String),
        status: Schema.NullOr(Schema.String),
        allowFailure: Schema.Boolean,
        webPath: Schema.NullOr(Schema.String),
        stage: Schema.NullOr(Schema.Struct({ name: Schema.NullOr(Schema.String) })),
        downstreamPipeline: Schema.NullOr(Schema.Struct({ id: Schema.String })),
      }),
    ),
  }),
);
const RawPipelineJobs = {
  active: RawJobs,
  failed: RawJobs,
  manual: RawJobs,
  passed: Schema.NullOr(Schema.Struct({ count: Schema.Int })),
};
type RawPipelineJobs = Schema.Struct.Type<typeof RawPipelineJobs>;

const decodePipeline = decodeJsonResult(
  Schema.Struct({
    data: Schema.Struct({
      project: Schema.NullOr(
        Schema.Struct({
          pipeline: Schema.NullOr(
            Schema.Struct({
              id: Schema.String,
              status: Schema.String,
              path: Schema.NullOr(Schema.String),
              ref: Schema.NullOr(Schema.String),
              sha: Schema.NullOr(Schema.String),
              ...RawPipelineJobs,
              bridges: Schema.NullOr(
                Schema.Struct({
                  nodes: Schema.Array(
                    Schema.Struct({
                      downstreamPipeline: Schema.NullOr(Schema.Struct(RawPipelineJobs)),
                    }),
                  ),
                }),
              ),
            }),
          ),
        }),
      ),
    }),
  }),
);

const decodePipelineForCommit = decodeJsonResult(
  Schema.Struct({
    data: Schema.Struct({
      project: Schema.NullOr(
        Schema.Struct({
          pipelines: Schema.NullOr(
            Schema.Struct({ nodes: Schema.Array(Schema.Struct({ id: Schema.String })) }),
          ),
        }),
      ),
    }),
  }),
);

const pipelineNumber = (gid: string) => Number(gid.slice(PIPELINE_GID.length));

/** Null when the project has no such pipeline, or the account cannot see it. */
export function decodePipelineJson(
  raw: string,
  origin: string,
): Result.Result<ProviderPipeline | null, unknown> {
  return Result.map(decodePipeline(raw), ({ data }) => {
    const pipeline = data.project?.pipeline;
    if (pipeline == null) return null;
    const urlOf = (webPath: string | null) => (webPath === null ? null : `${origin}${webPath}`);
    const jobs = (
      owner: RawPipelineJobs,
      state: "active" | "failed" | "manual",
      child: boolean,
    ): ReadonlyArray<ProviderPipelineJob> =>
      (owner[state]?.nodes ?? []).flatMap((job) =>
        // With `strategy: depend` a trigger job runs for as long as its child waits on a manual
        // job, so the child's own jobs answer for it. A grandchild's jobs are not read.
        (!child && job.downstreamPipeline !== null) ||
        (state === "failed" && job.status === "FAILED" && job.allowFailure)
          ? []
          : [
              {
                name: job.name ?? "job",
                stage: job.stage?.name ?? null,
                status: (job.status ?? "unknown").toLowerCase(),
                url: urlOf(job.webPath),
              },
            ],
      );
    const children = (pipeline.bridges?.nodes ?? []).flatMap(({ downstreamPipeline }) =>
      downstreamPipeline === null ? [] : [downstreamPipeline],
    );
    const every = (state: "active" | "failed" | "manual") => [
      ...jobs(pipeline, state, false),
      ...children.flatMap((child) => jobs(child, state, true)),
    ];
    const id = pipelineNumber(pipeline.id);
    return {
      id,
      title: `pipeline #${id}`,
      url: urlOf(pipeline.path),
      ref: pipeline.ref,
      sha: pipeline.sha,
      status: pipeline.status.toLowerCase(),
      active: every("active"),
      failed: every("failed"),
      manual: every("manual"),
      passed: [pipeline, ...children].reduce((sum, { passed }) => sum + (passed?.count ?? 0), 0),
    };
  });
}

export function decodePipelineForCommitJson(raw: string): Result.Result<number | null, unknown> {
  return Result.map(decodePipelineForCommit(raw), ({ data }) => {
    const id = data.project?.pipelines?.nodes[0]?.id;
    return id === undefined ? null : pipelineNumber(id);
  });
}
