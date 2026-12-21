import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import { PIPELINE_WATCH_THREAD_CONDITION } from "../../orchestration-v2/pipelineWatch.ts";

/** The pipeline watch sweep, live thread lists and keep-awake find watching threads here. */
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql.unsafe(`
    CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_pipeline_watch_idx
    ON orchestration_v2_projection_threads(thread_id)
    WHERE ${PIPELINE_WATCH_THREAD_CONDITION}
  `);
});
