#pragma once

namespace duckdb {

static constexpr const char DUCKORCH_FEATURE_SQL[] = R"ducksql(
-- Read one task's attempts in a half-open time range with duration, rows, retries and error details.
CREATE MACRO main.orch_run_history(p_task, p_start, p_end) AS TABLE
SELECT run_id, pipeline_run_id, status, started_at, finished_at, finished_at - started_at AS duration,
       rows_count, retry_count, error_message
FROM __orch__.runs
WHERE task_name = p_task AND started_at >= p_start AND started_at < p_end
ORDER BY started_at DESC, run_id DESC;

-- Find the latest recorded run for every registered task, including tasks that have never run.
CREATE MACRO main.orch_latest_runs() AS TABLE
SELECT t.name AS task_name, r.run_id, r.status, r.started_at, r.finished_at
FROM __orch__.tasks t LEFT JOIN __orch__.runs r ON r.task_name = t.name
QUALIFY row_number() OVER (PARTITION BY t.name ORDER BY r.started_at DESC NULLS LAST, r.run_id DESC) = 1
ORDER BY t.name;

-- Summarize daily task outcomes and reported row counts by status.
CREATE MACRO main.orch_run_daily(p_start, p_end) AS TABLE
SELECT started_at::DATE AS run_day, task_name, status, count(*) AS runs, sum(rows_count) AS rows_written
FROM __orch__.runs WHERE started_at >= p_start AND started_at < p_end
GROUP BY ALL ORDER BY run_day, task_name, status;

-- Measure typical, 95th-percentile and maximum wall-clock duration for successful runs.
CREATE MACRO main.orch_duration_profile(p_start, p_end) AS TABLE
SELECT task_name, count(*) AS completed, median(seconds) AS median_seconds,
       quantile_cont(seconds, 0.95) AS p95_seconds, max(seconds) AS max_seconds
FROM (SELECT task_name, epoch(finished_at - started_at) AS seconds
      FROM __orch__.runs WHERE status = 'success' AND started_at >= p_start AND started_at < p_end
        AND finished_at >= started_at) completed_runs
GROUP BY task_name ORDER BY task_name;

-- Identify tasks whose most recent completed attempts form an unbroken failure streak.
CREATE MACRO main.orch_failure_streaks() AS TABLE
WITH ordered AS (
    SELECT task_name, status, started_at,
           count(*) FILTER (WHERE status = 'success') OVER (
               PARTITION BY task_name ORDER BY started_at DESC, run_id DESC ROWS UNBOUNDED PRECEDING) AS newer_successes
    FROM __orch__.runs WHERE status IN ('success', 'failed')
)
SELECT task_name, count(*) AS consecutive_failures, min(started_at) AS first_failure, max(started_at) AS last_failure
FROM ordered WHERE status = 'failed' AND newer_successes = 0 GROUP BY task_name ORDER BY task_name;

-- Measure retry volume and count runs that succeeded after a retry.
CREATE MACRO main.orch_retry_summary(p_start, p_end) AS TABLE
SELECT task_name, count(*) AS runs, count(*) FILTER (WHERE retry_count > 0) AS retried_runs,
       sum(coalesce(retry_count, 0)) AS retries, count(*) FILTER (WHERE retry_count > 0 AND status = 'success') AS recovered
FROM __orch__.runs WHERE started_at >= p_start AND started_at < p_end GROUP BY task_name ORDER BY task_name;

-- Reconstruct which recorded runs overlapped an instant, including runs that have since finished.
CREATE MACRO main.orch_active_at(p_at) AS TABLE
SELECT task_name, pipeline_run_id, run_id, started_at, p_at::TIMESTAMP - started_at AS elapsed
FROM __orch__.runs WHERE started_at <= p_at AND (finished_at IS NULL OR p_at < finished_at)
ORDER BY started_at, run_id;

-- Report the observed start, completion, task counts and row totals for one pipeline run.
CREATE MACRO main.orch_pipeline_summary(p_pipeline) AS TABLE
SELECT pipeline_run_id, min(started_at) AS started_at,
       CASE WHEN count(*) = count(finished_at) THEN max(finished_at) END AS finished_at,
       count(*) AS runs, count(DISTINCT task_name) AS tasks,
       count(*) FILTER (WHERE status = 'failed') AS failures,
       count(*) FILTER (WHERE status = 'success') AS successes, sum(rows_count) AS reported_rows
FROM __orch__.runs WHERE pipeline_run_id = p_pipeline GROUP BY pipeline_run_id;

-- Find all registered prerequisite paths' distinct upstream task names. Cycles terminate and the starting task is excluded.
CREATE MACRO main.orch_task_ancestors(p_task) AS TABLE
WITH RECURSIVE reach(task_name) AS (
    SELECT name FROM __orch__.tasks WHERE name = p_task
    UNION
    SELECT t.name FROM reach r JOIN __orch__.task_edges e ON e.downstream = r.task_name
    JOIN __orch__.tasks t ON t.name = e.upstream
)
SELECT task_name FROM reach WHERE task_name <> p_task ORDER BY task_name;

-- List every distinct task affected downstream of a named task. Multiple paths to one task count once.
CREATE MACRO main.orch_task_descendants(p_task) AS TABLE
WITH RECURSIVE reach(task_name) AS (
    SELECT name FROM __orch__.tasks WHERE name = p_task
    UNION
    SELECT t.name FROM reach r JOIN __orch__.task_edges e ON e.upstream = r.task_name
    JOIN __orch__.tasks t ON t.name = e.downstream
)
SELECT task_name FROM reach WHERE task_name <> p_task ORDER BY task_name;

-- Find tasks eligible for a first run or retry after all direct parents succeeded in the named pipeline.
CREATE MACRO main.orch_ready_tasks(p_pipeline) AS TABLE
WITH latest AS (
    SELECT task_name, status, finished_at FROM __orch__.runs WHERE pipeline_run_id = p_pipeline
    QUALIFY row_number() OVER (PARTITION BY task_name ORDER BY started_at DESC NULLS LAST, run_id DESC) = 1
)
SELECT t.name AS task_name FROM __orch__.tasks t LEFT JOIN latest own ON own.task_name = t.name
WHERE p_pipeline IS NOT NULL AND (own.task_name IS NULL OR (own.finished_at IS NOT NULL AND own.status IN ('failed','skipped')))
  AND NOT EXISTS (SELECT 1 FROM __orch__.task_edges e LEFT JOIN latest parent ON parent.task_name = e.upstream
                  WHERE e.downstream = t.name AND parent.status IS DISTINCT FROM 'success')
ORDER BY t.name;

-- Find dependency edges with an unregistered upstream or downstream endpoint.
CREATE MACRO main.orch_orphan_edges() AS TABLE
SELECT e.upstream, e.downstream, a.name IS NULL AS missing_upstream, b.name IS NULL AS missing_downstream
FROM __orch__.task_edges e LEFT JOIN __orch__.tasks a ON a.name = e.upstream
LEFT JOIN __orch__.tasks b ON b.name = e.downstream
WHERE a.name IS NULL OR b.name IS NULL ORDER BY e.upstream, e.downstream;

-- Check each asset's last successful materialization against its freshness policy as of an instant.
CREATE MACRO main.orch_asset_freshness(p_at) AS TABLE
WITH latest AS (
    SELECT asset_name, max(materialized_at) AS last_success FROM __orch__.asset_materializations
    WHERE status = 'success' AND materialized_at <= p_at GROUP BY asset_name
)
SELECT a.name AS asset_name, last_success, a.freshness_lag_seconds AS policy_seconds,
       epoch(p_at::TIMESTAMP - last_success) AS age_seconds,
       CASE WHEN p_at IS NULL OR a.freshness_lag_seconds IS NULL THEN 'unconfigured'
            WHEN last_success IS NULL THEN 'never_materialized'
            WHEN age_seconds > a.freshness_lag_seconds THEN 'stale' ELSE 'fresh' END AS freshness
FROM __orch__.assets a LEFT JOIN latest l ON l.asset_name = a.name ORDER BY a.name;

-- List registered partitions still pending after the latest attempt, including partitions with no attempts.
CREATE MACRO main.orch_partition_backlog(p_asset) AS TABLE
WITH latest AS (
    SELECT partition_key, status, materialized_at FROM __orch__.asset_materializations WHERE asset_name = p_asset
    QUALIFY row_number() OVER (PARTITION BY partition_key ORDER BY materialized_at DESC) = 1
)
SELECT p.partition_key, l.status AS last_status, l.materialized_at AS last_attempt
FROM __orch__.asset_partitions p LEFT JOIN latest l USING (partition_key)
WHERE p.asset_name = p_asset AND l.status IS DISTINCT FROM 'success' ORDER BY p.partition_key;

-- Report successful, failed and unattempted registered partition counts across assets.
CREATE MACRO main.orch_partition_coverage() AS TABLE
WITH latest AS (
    SELECT asset_name, partition_key, status FROM __orch__.asset_materializations
    QUALIFY row_number() OVER (PARTITION BY asset_name, partition_key ORDER BY materialized_at DESC) = 1
)
SELECT a.name AS asset_name, count(p.partition_key) AS registered,
       count(*) FILTER (WHERE l.status = 'success') AS successful,
       count(*) FILTER (WHERE l.status = 'failed') AS failed,
       count(*) FILTER (WHERE p.partition_key IS NOT NULL AND l.partition_key IS NULL) AS unattempted
FROM __orch__.assets a LEFT JOIN __orch__.asset_partitions p ON p.asset_name = a.name
LEFT JOIN latest l ON (l.asset_name, l.partition_key) = (p.asset_name, p.partition_key)
GROUP BY a.name ORDER BY a.name;

-- Compare row and byte counts with the preceding successful materialization of the same partition.
CREATE MACRO main.orch_materialization_deltas(p_asset, p_partition) AS TABLE
SELECT materialized_at, rows, bytes,
       rows - lag(rows) OVER w AS row_delta, bytes - lag(bytes) OVER w AS byte_delta
FROM __orch__.asset_materializations WHERE asset_name = p_asset AND partition_key = p_partition AND status = 'success'
WINDOW w AS (ORDER BY materialized_at) ORDER BY materialized_at;

-- List checks still failing at an instant with their latest observed value and declared severity.
CREATE MACRO main.orch_check_failures(p_at) AS TABLE
WITH latest AS (
    SELECT * FROM __orch__.asset_check_results WHERE executed_at <= p_at
    QUALIFY row_number() OVER (PARTITION BY asset_name, check_name ORDER BY executed_at DESC) = 1
)
SELECT r.asset_name, r.check_name, r.executed_at, r.actual_value, c.severity, c.expect_type, c.expect_value
FROM latest r LEFT JOIN __orch__.asset_checks c USING (asset_name, check_name)
WHERE r.status = 'fail' ORDER BY r.asset_name, r.check_name;

-- Read failure and recovery transitions without repeated observations of the same check status.
CREATE MACRO main.orch_check_transitions(p_asset, p_check) AS TABLE
WITH observations AS (
    SELECT executed_at, status, lag(status) OVER (ORDER BY executed_at) AS previous_status, actual_value
    FROM __orch__.asset_check_results WHERE asset_name = p_asset AND check_name = p_check
)
SELECT * FROM observations WHERE previous_status IS NOT NULL AND status IS DISTINCT FROM previous_status
ORDER BY executed_at;

-- Locate directly consuming tasks, their owners and their declared output datasets.
CREATE MACRO main.orch_dataset_consumers(p_dataset) AS TABLE
SELECT name AS task_name, owner, outputs
FROM __orch__.tasks WHERE list_contains(inputs, p_dataset) ORDER BY name;

-- Inspect recorded ingestion-schema changes after a version with the corresponding schema hash.
CREATE MACRO main.orch_schema_drift(p_dataset, p_after_version) AS TABLE
SELECT c.version, c.change_kind, c.column_name, c.from_type, c.to_type, c.applied_at, s.schema_hash
FROM __orch__.ingest_schema_changes c LEFT JOIN __orch__.ingest_schemas s USING (dataset, version)
WHERE c.dataset = p_dataset AND c.version > p_after_version ORDER BY c.version, c.column_name, c.change_kind;
)ducksql";

} // namespace duckdb
