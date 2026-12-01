# Pipeline operations in SQL

After `LOAD duckorch` and `PRAGMA orch_init`, query these read-only table macros in the current database. Time ranges include the start and exclude the end. Wrap each query in another `SELECT` to filter, join or export its rows.

### orch_run_history

Read one task's attempts in a half-open time range with duration, rows, retries and error details.

```sql
SELECT * FROM orch_run_history('extract', TIMESTAMP '2026-01-01', TIMESTAMP '2026-02-01');
```

### orch_latest_runs

Find the latest recorded run for every registered task, including tasks that have never run.

```sql
SELECT * FROM orch_latest_runs();
```

### orch_run_daily

Summarize daily task outcomes and reported row counts by status.

```sql
SELECT * FROM orch_run_daily(TIMESTAMP '2026-01-01', TIMESTAMP '2026-02-01');
```

### orch_duration_profile

Measure typical, 95th-percentile and maximum wall-clock duration for successful runs.

```sql
SELECT * FROM orch_duration_profile(TIMESTAMP '2026-01-01', TIMESTAMP '2026-02-01');
```

### orch_failure_streaks

Identify tasks whose most recent completed attempts form an unbroken failure streak.

```sql
SELECT * FROM orch_failure_streaks();
```

### orch_retry_summary

Measure retry volume and count runs that succeeded after a retry.

```sql
SELECT * FROM orch_retry_summary(TIMESTAMP '2026-01-01', TIMESTAMP '2026-02-01');
```

### orch_active_at

Reconstruct which recorded runs overlapped an instant, including runs that have since finished.

```sql
SELECT * FROM orch_active_at(TIMESTAMP '2026-01-01 00:00:30');
```

### orch_pipeline_summary

Report the observed start, completion, task counts and row totals for one pipeline run.

```sql
SELECT * FROM orch_pipeline_summary('00000000-0000-0000-0000-000000000001'::UUID);
```

### orch_task_ancestors

Find all registered prerequisite paths' distinct upstream task names. Cycles terminate and the starting task is excluded.

```sql
SELECT * FROM orch_task_ancestors('publish');
```

### orch_task_descendants

List every distinct task affected downstream of a named task. Multiple paths to one task count once.

```sql
SELECT * FROM orch_task_descendants('extract');
```

### orch_ready_tasks

Find tasks eligible for a first run or retry after all direct parents succeeded in the named pipeline.

```sql
SELECT * FROM orch_ready_tasks('00000000-0000-0000-0000-000000000001'::UUID);
```

### orch_orphan_edges

Find dependency edges with an unregistered upstream or downstream endpoint.

```sql
SELECT * FROM orch_orphan_edges();
```

### orch_asset_freshness

Check each asset's last successful materialization against its freshness policy as of an instant.

```sql
SELECT * FROM orch_asset_freshness(TIMESTAMP '2026-01-03');
```

### orch_partition_backlog

List registered partitions still pending after the latest attempt, including partitions with no attempts.

```sql
SELECT * FROM orch_partition_backlog('sales');
```

### orch_partition_coverage

Report successful, failed and unattempted registered partition counts across assets.

```sql
SELECT * FROM orch_partition_coverage();
```

### orch_materialization_deltas

Compare row and byte counts with the preceding successful materialization of the same partition.

```sql
SELECT * FROM orch_materialization_deltas('sales', 'a');
```

### orch_check_failures

List checks still failing at an instant with their latest observed value and declared severity.

```sql
SELECT * FROM orch_check_failures(TIMESTAMP '2026-01-03');
```

### orch_check_transitions

Read failure and recovery transitions without repeated observations of the same check status.

```sql
SELECT * FROM orch_check_transitions('sales', 'volume');
```

### orch_dataset_consumers

Locate directly consuming tasks, their owners and their declared output datasets.

```sql
SELECT * FROM orch_dataset_consumers('raw_sales');
```

### orch_schema_drift

Inspect recorded ingestion-schema changes after a version with the corresponding schema hash.

```sql
SELECT * FROM orch_schema_drift('raw_sales', 1);
```
