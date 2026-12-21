/**
 * Threads that list a pipeline watch. Migration 174 indexes exactly this condition, so readers
 * must spell it the same for SQLite to use that index.
 */
export const PIPELINE_WATCH_THREAD_CONDITION = `deleted_at IS NULL AND archived_at IS NULL
  AND (CASE WHEN json_valid(payload_json) THEN json_type(payload_json, '$.pipelineWatches[0]') END) IS NOT NULL`;
