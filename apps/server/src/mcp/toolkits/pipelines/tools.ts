import {
  McpCapabilityUnavailableError,
  OrchestratorMcpFailure,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as PipelineWatchService from "../../../pipelineWatch/PipelineWatchService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const PipelineToolError = Schema.Union([
  McpCapabilityUnavailableError,
  OrchestratorMcpFailure,
  PipelineWatchService.PipelineWatchError,
]);

const dependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  PipelineWatchService.PipelineWatchService,
];

const WatchPipelineTool = Tool.make("watch_pipeline", {
  description:
    "Watch CI for this thread outside an open PR, such as on main after a merge: a GitLab pipeline with its child pipelines, or a GitHub Actions run, or the runs a push of a commit started (any other run: pass its URL). T3 wakes you when a job fails, and once when nothing more runs by itself: passed, failed, canceled, or waiting for someone to start or approve a job. After this call, end your turn; do not poll with glab or gh. The watch ends by itself. For an open PR's checks, use watch_pull_request.",
  parameters: Schema.Struct({
    url: Schema.optional(
      TrimmedNonEmptyString.annotate({
        description: "Pipeline or workflow run URL. Or pass sha and ref.",
      }),
    ),
    sha: Schema.optional(
      TrimmedNonEmptyString.annotate({
        description: "Full commit SHA, such as the merge commit. Its pipeline may not exist yet.",
      }),
    ),
    ref: Schema.optional(
      TrimmedNonEmptyString.annotate({ description: "Branch or tag the commit's CI runs on." }),
    ),
    repository: Schema.optional(
      TrimmedNonEmptyString.annotate({
        description: "owner/repo for sha. Default: this project's.",
      }),
    ),
    host: Schema.optional(
      TrimmedNonEmptyString.annotate({ description: "Default: this project's host." }),
    ),
  }),
  success: Schema.Struct({
    watching: Schema.Boolean,
    wasWatching: Schema.Boolean,
    host: Schema.String,
    repository: Schema.String,
    pipelineId: Schema.NullOr(Schema.Int),
    url: Schema.NullOr(Schema.String),
    status: Schema.NullOr(Schema.String),
  }),
  failure: PipelineToolError,
  dependencies,
})
  .annotate(Tool.Title, "Watch pipeline")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const UnwatchPipelineTool = Tool.make("unwatch_pipeline", {
  description:
    "Stop watching a pipeline or workflow run for this thread. Without url, stop all of its watches.",
  parameters: Schema.Struct({ url: Schema.optional(TrimmedNonEmptyString) }),
  success: Schema.Struct({ stopped: Schema.Int }),
  failure: PipelineToolError,
  dependencies,
})
  .annotate(Tool.Title, "Stop watching pipeline")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const PipelinesToolkit = Toolkit.make(WatchPipelineTool, UnwatchPipelineTool);
