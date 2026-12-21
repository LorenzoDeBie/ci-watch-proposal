import * as Effect from "effect/Effect";

import * as PipelineWatchService from "../../../pipelineWatch/PipelineWatchService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { PipelinesToolkit } from "./tools.ts";

const callerThreadId = Effect.fnUntraced(function* (tool: string) {
  const scope = yield* McpInvocationContext.requireMcpCapability("pull-requests");
  return (yield* McpInvocationContext.requireThreadScope(scope, tool)).thread.threadId;
});

const make = Effect.gen(function* () {
  const pipelines = yield* PipelineWatchService.PipelineWatchService;
  return {
    watch_pipeline: McpToolAccess.actsAsCaller((target) =>
      Effect.flatMap(callerThreadId("watch_pipeline"), (threadId) =>
        pipelines.watch({ threadId, target }),
      ),
    ),
    unwatch_pipeline: McpToolAccess.actsAsCaller(({ url }) =>
      Effect.flatMap(callerThreadId("unwatch_pipeline"), (threadId) =>
        pipelines.unwatch({ threadId, url }),
      ),
    ),
  } satisfies McpToolAccess.Handlers<typeof PipelinesToolkit.tools>;
});

export const layer = McpToolAccess.toLayer(PipelinesToolkit, make);
