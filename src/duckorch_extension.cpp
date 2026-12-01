#define DUCKDB_EXTENSION_MAIN

#include "run_insights_sql.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckorch_extension.hpp"
#include "duckorch.h"

#include "duckdb.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/pragma_function.hpp"
#include "duckdb/parser/parsed_data/create_pragma_function_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "yyjson.hpp"

#include <array>
#include <atomic>
#include <cstdlib>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <map>
#include <mutex>
#include <set>
#include <sstream>
#include <thread>

namespace duckdb {

// Pipeline namespace, used for OpenLineage events. Set via SET orch_namespace.
static string g_orch_namespace = "duckdb";
static std::atomic<int> g_max_parallel{1};

// ParserExtension: capture column lineage for queries that don't go through
// PRAGMA orch_run (PreparedStatements, ad-hoc INSERT/CTAS, dynamic SQL).
// Disabled by default. Toggled via SET orch_capture_interactive=true.
static std::atomic<bool> g_capture_interactive{false};
// Database pointer stashed at LoadInternal time so the parser callback (which
// runs without a ClientContext) can open its own Connection.
static DatabaseInstance *g_db_for_capture = nullptr;
// Thread-local recursion guard so internal con.Query() calls don't loop.
static thread_local bool g_inside_capture = false;

struct OlDataset {
	string ns;
	string name;
};

// Forward declarations
static string OlEventJson(const string &event_type, const string &event_time,
                          const string &run_id, const string &pipeline_run_id,
                          const string &job_namespace, const string &job_name,
                          const std::vector<OlDataset> &inputs,
                          const std::vector<OlDataset> &outputs,
                          const string &error_message);
static void EmitOlEvent(const string &json);
static string JsonEscape(const string &s);
static string ResolveDatasetNamespace(ClientContext &context, const string &table_name);
static string RecordColumnLineage(Connection &con, const string &task_sql,
                                   const string &task_name,
                                   const std::vector<OlDataset> &task_inputs);
static string BuildColumnLineageFacet(const string &cl_extractor_json,
                                       const std::vector<OlDataset> &task_inputs);

// ========================================================================
// FFI helpers
// ========================================================================

// Call a Rust FFI that returns (ptr, len) into out-params and convert to std::string.
// On error returns empty string.
template <typename CallFn>
static std::string CallRustString(CallFn &&fn, bool &ok) {
	uint8_t *ptr = nullptr;
	size_t len = 0;
	int32_t rc = fn(&ptr, &len);
	std::string result;
	if (rc == 0 && ptr != nullptr && len > 0) {
		result.assign(reinterpret_cast<const char *>(ptr), len);
		ok = true;
	} else {
		if (ptr != nullptr && len > 0) {
			// Error JSON in buffer; surface as exception payload
			result.assign(reinterpret_cast<const char *>(ptr), len);
		}
		ok = false;
	}
	if (ptr != nullptr) {
		orch_string_free(ptr, len);
	}
	return result;
}

// ========================================================================
// Scalar functions: pure transforms
// ========================================================================

static void OrchHelloFunc(DataChunk &args, ExpressionState &state, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(
	    args.data[0], result, args.size(),
	    [&](string_t input) -> optional<string_t> {
		    uint8_t buf[256];
		    int32_t n = orch_hello(reinterpret_cast<const uint8_t *>(input.GetData()),
		                            input.GetSize(), buf, sizeof(buf));
		    if (n < 0) {
			    return {};
		    }
		    return StringVector::AddString(result, reinterpret_cast<const char *>(buf), n);
	    });
}

static void OrchExtractIoFunc(DataChunk &args, ExpressionState &state, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(
	    args.data[0], result, args.size(),
	    [&](string_t sql) -> optional<string_t> {
		    bool ok = false;
		    auto json = CallRustString(
		        [&](uint8_t **op, size_t *ol) {
			        return orch_extract_io(
			            reinterpret_cast<const uint8_t *>(sql.GetData()), sql.GetSize(), op, ol);
		            },
		        ok);
		    if (!ok) {
			    return {};
		    }
		    return StringVector::AddString(result, json);
	    });
}

static void OrchParseTaskFunc(DataChunk &args, ExpressionState &state, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(),
	    [&](string_t sql, string_t fp) -> string_t {
		    bool ok = false;
		    auto json = CallRustString(
		        [&](uint8_t **op, size_t *ol) {
			        return orch_parse_task(
			            reinterpret_cast<const uint8_t *>(sql.GetData()), sql.GetSize(),
			            reinterpret_cast<const uint8_t *>(fp.GetData()), fp.GetSize(), op, ol);
		            },
		        ok);
		    return StringVector::AddString(result, json);
	    });
}

static void OrchLoadDirectoryFunc(DataChunk &args, ExpressionState &state, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(
	    args.data[0], result, args.size(),
	    [&](string_t path) -> string_t {
		    bool ok = false;
		    auto json = CallRustString(
		        [&](uint8_t **op, size_t *ol) {
			        return orch_load_directory(
			            reinterpret_cast<const uint8_t *>(path.GetData()), path.GetSize(), op, ol);
		            },
		        ok);
		    return StringVector::AddString(result, json);
	    });
}

static void OrchBuildDagFunc(DataChunk &args, ExpressionState &state, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(
	    args.data[0], result, args.size(),
	    [&](string_t json) -> string_t {
		    bool ok = false;
		    auto out = CallRustString(
		        [&](uint8_t **op, size_t *ol) {
			        return orch_build_dag(
			            reinterpret_cast<const uint8_t *>(json.GetData()), json.GetSize(), op, ol);
		            },
		        ok);
		    return StringVector::AddString(result, out);
	    });
}

static void OrchRenderMermaidFunc(DataChunk &args, ExpressionState &state, Vector &result) {
	TernaryExecutor::Execute<string_t, int32_t, string_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(),
	    [&](string_t dag_json, int32_t mode, string_t statuses_json) -> string_t {
		    bool ok = false;
		    auto out = CallRustString(
		        [&](uint8_t **op, size_t *ol) {
			        return orch_render_mermaid(
			            reinterpret_cast<const uint8_t *>(dag_json.GetData()), dag_json.GetSize(),
			            mode,
			            reinterpret_cast<const uint8_t *>(statuses_json.GetData()),
			            statuses_json.GetSize(), op, ol);
		            },
		        ok);
		    return StringVector::AddString(result, out);
	    });
}

static void OrchDownstreamOfFunc(DataChunk &args, ExpressionState &state, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(),
	    [&](string_t json, string_t failed) -> string_t {
		    bool ok = false;
		    auto out = CallRustString(
		        [&](uint8_t **op, size_t *ol) {
			        return orch_downstream_of(
			            reinterpret_cast<const uint8_t *>(json.GetData()), json.GetSize(),
			            reinterpret_cast<const uint8_t *>(failed.GetData()), failed.GetSize(),
			            op, ol);
		            },
		        ok);
		    return StringVector::AddString(result, out);
	    });
}

// ========================================================================
// PRAGMA: orch_init — create __orch__ schema and tables
// ========================================================================

// Schema setup SQL, broken into individual statements for direct execution.
static const char *kOrchSchemaSql = R"(
CREATE SCHEMA IF NOT EXISTS __orch__;

CREATE TABLE IF NOT EXISTS __orch__.tasks (
    name VARCHAR PRIMARY KEY,
    description VARCHAR,
    owner VARCHAR,
    sql VARCHAR NOT NULL,
    inputs VARCHAR[],
    outputs VARCHAR[],
    depends_on VARCHAR[],
    schedule_cron VARCHAR,
    retries INT DEFAULT 0,
    timeout_seconds INT,
    incremental_by VARCHAR,
    tags VARCHAR[],
    file_path VARCHAR,
    registered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    -- Phase 14: serialized PartitionDef (serde JSON) when the task carries
    -- a `-- @partitions_by ...` header. NULL = unpartitioned task.
    partitions_json VARCHAR,
    -- Phase 14: declared `-- @param name:TYPE` specs as a JSON array of
    -- `{name, ty}`. Re-hydrated at execution time so RunSingleTask knows
    -- which params to bind via DuckDB PREPARE.
    params_json VARCHAR
);
-- Tolerate older databases that pre-date Phase 14: add the new columns
-- if they are missing. NULL default keeps the unpartitioned path intact.
ALTER TABLE __orch__.tasks ADD COLUMN IF NOT EXISTS partitions_json VARCHAR;
ALTER TABLE __orch__.tasks ADD COLUMN IF NOT EXISTS params_json VARCHAR;

CREATE TABLE IF NOT EXISTS __orch__.runs (
    run_id UUID PRIMARY KEY,
    pipeline_run_id UUID,
    task_name VARCHAR,
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    status VARCHAR,
    rows_count BIGINT,
    error_message VARCHAR,
    error_context_json VARCHAR,
    retry_count INT DEFAULT 0,
    last_processed_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS __orch__.lineage_edges (
    src_dataset VARCHAR,
    dst_dataset VARCHAR,
    via_task VARCHAR,
    transform_type VARCHAR,
    discovered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source VARCHAR,
    PRIMARY KEY (src_dataset, dst_dataset, via_task)
);

CREATE TABLE IF NOT EXISTS __orch__.task_edges (
    upstream VARCHAR,
    downstream VARCHAR,
    PRIMARY KEY (upstream, downstream)
);

CREATE TABLE IF NOT EXISTS __orch__.tests (
    task_name VARCHAR,
    test_idx INT,
    query VARCHAR,
    assertion VARCHAR,
    PRIMARY KEY (task_name, test_idx)
);

DROP TABLE IF EXISTS __orch__.column_lineage;
CREATE TABLE __orch__.column_lineage (
    src_dataset VARCHAR,
    src_column VARCHAR,
    dst_dataset VARCHAR,
    dst_column VARCHAR,
    via_task VARCHAR,
    transform_kind VARCHAR,
    subtype VARCHAR,
    description VARCHAR,
    discovered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Phase 13: Asset 一級化 — Asset, Materialization history, Asset edges.
CREATE TABLE IF NOT EXISTS __orch__.assets (
    name VARCHAR PRIMARY KEY,
    kind VARCHAR,
    location VARCHAR,
    group_name VARCHAR,
    owner VARCHAR,
    description VARCHAR,
    code_version VARCHAR,
    defined_by_task VARCHAR,
    tags VARCHAR[],
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS __orch__.asset_materializations (
    asset_name VARCHAR,
    partition_key VARCHAR DEFAULT '__default__',
    materialized_at TIMESTAMP,
    run_id UUID,
    rows BIGINT,
    bytes BIGINT,
    status VARCHAR,
    PRIMARY KEY (asset_name, partition_key, materialized_at)
);

CREATE TABLE IF NOT EXISTS __orch__.asset_edges (
    upstream_asset VARCHAR,
    downstream_asset VARCHAR,
    via_task VARCHAR,
    edge_type VARCHAR,
    PRIMARY KEY (upstream_asset, downstream_asset, via_task)
);

-- Phase 14: per-Asset partition registry. One row per (asset, key) tuple
-- expanded from `@partitions_by` at registration time. `dimension_values`
-- is a JSON string (`{"date":"2026-05-17","region":"jp"}` for Multi,
-- `{"partition_key":"jp"}` for Static, `{"partition_key":"2026-05-17"}`
-- for Daily). Re-registration is idempotent via INSERT OR IGNORE.
CREATE TABLE IF NOT EXISTS __orch__.asset_partitions (
    asset_name VARCHAR,
    partition_key VARCHAR,
    dimension_values VARCHAR,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (asset_name, partition_key)
);

-- Phase 15: AutomationCondition + @target_lag. Columns are added to the
-- existing assets table so any pre-Phase15 database picks them up via the
-- ALTER ... ADD COLUMN IF NOT EXISTS guard.
ALTER TABLE __orch__.assets ADD COLUMN IF NOT EXISTS automation_condition VARCHAR;
ALTER TABLE __orch__.assets ADD COLUMN IF NOT EXISTS target_lag_seconds BIGINT;

-- Per-tick evaluation log. PK on (asset_name, evaluated_at) keeps history
-- ordered and replayable; the sensor inserts one row per asset per tick.
CREATE TABLE IF NOT EXISTS __orch__.automation_evaluations (
    asset_name VARCHAR,
    evaluated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    condition_met BOOLEAN,
    reason VARCHAR,
    PRIMARY KEY (asset_name, evaluated_at)
);

-- Phase 16: Freshness policy + Asset Check ------------------------------
--
-- `freshness_lag_seconds` lives on the assets row so the sensor's
-- BuildEvalContextJson can pass it to the FreshnessViolated evaluator with
-- one extra column lookup (no join). Wired from the `-- @freshness ...`
-- header.
ALTER TABLE __orch__.assets ADD COLUMN IF NOT EXISTS freshness_lag_seconds BIGINT;

-- Phase 18: SQLMesh-style interval tracking for on_interval() ----------
--
-- Append-only log of computed intervals. The sensor INSERTs a row after
-- each successful task run that was triggered by on_interval(); the
-- evaluator loads all success rows as `stored_intervals` in EvalContext
-- so compute_missing() can find gaps without re-running done intervals.
--
-- `interval_unit` mirrors IntervalUnit DSL strings ("daily"|"hourly"|"5min").
-- `start_ts` / `end_ts` are epoch seconds, half-open [start, end).
-- `status` is 'success' (done) or 'removed' (restatement soft-delete).
CREATE TABLE IF NOT EXISTS __orch__.asset_intervals (
    asset_name   VARCHAR,
    interval_unit VARCHAR,
    start_ts     BIGINT,
    end_ts       BIGINT,
    status       VARCHAR DEFAULT 'success',
    run_id       UUID,
    created_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (asset_name, start_ts, end_ts)
);

-- Interval tracking config lives on the asset row so BuildEvalContextJson
-- can pass interval_start_ts straight through without an extra join.
-- `lookback` / `allow_partials` mirror the SQLMesh model properties of the
-- same names (late-data re-processing / include the in-progress interval).
ALTER TABLE __orch__.assets ADD COLUMN IF NOT EXISTS interval_unit VARCHAR;
ALTER TABLE __orch__.assets ADD COLUMN IF NOT EXISTS interval_start_ts BIGINT;
ALTER TABLE __orch__.assets ADD COLUMN IF NOT EXISTS lookback INTEGER DEFAULT 0;
ALTER TABLE __orch__.assets ADD COLUMN IF NOT EXISTS allow_partials BOOLEAN DEFAULT false;

-- One row per declared `-- @check ...` (or legacy `-- @test ...` promoted
-- as `test_<N>`). Re-registration UPSERTs by (asset_name, check_name).
CREATE TABLE IF NOT EXISTS __orch__.asset_checks (
    asset_name VARCHAR,
    check_name VARCHAR,
    sql VARCHAR,
    expect_type VARCHAR,         -- 'eq' | 'gt' | 'lt' | 'between' | 'not_null'
    expect_value VARCHAR,        -- string-form; cast at compare time
    severity VARCHAR,            -- 'error' | 'warn'
    PRIMARY KEY (asset_name, check_name)
);

-- One row per check execution. PK includes executed_at so multiple runs
-- in the same second on different checks coexist; status is 'pass' or
-- 'fail'. actual_value is the scalar (column 0, row 0) returned by the
-- check SQL, rendered as VARCHAR for portability.
CREATE TABLE IF NOT EXISTS __orch__.asset_check_results (
    asset_name VARCHAR,
    check_name VARCHAR,
    run_id UUID,
    executed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR,              -- 'pass' | 'fail'
    actual_value VARCHAR,
    PRIMARY KEY (asset_name, check_name, executed_at)
);

-- Phase 19 (ingestion, P0) -------------------------------------------------
-- One row per distinct shape a normalized table has had. A new version is
-- only appended when the column set actually changes, so re-running an
-- unchanged load leaves the ledger alone.
CREATE TABLE IF NOT EXISTS __orch__.ingest_schemas (
    dataset VARCHAR,
    version INTEGER,
    schema_hash VARCHAR,
    parent_dataset VARCHAR,
    columns_json VARCHAR,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dataset, version)
);

-- What changed at each version, and the DDL that absorbed it. `column_removed`
-- rows carry no DDL: the column stays and takes NULLs.
CREATE TABLE IF NOT EXISTS __orch__.ingest_schema_changes (
    dataset VARCHAR,
    version INTEGER,
    change_kind VARCHAR,         -- 'table_created' | 'column_added'
                                 -- | 'column_removed' | 'type_widened'
    column_name VARCHAR,
    from_type VARCHAR,
    to_type VARCHAR,
    ddl VARCHAR,
    applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- One row per `PRAGMA orch_ingest_run`. load_id is the prefix of every
-- `_orch_id` written by that load, so rows can always be traced back.
CREATE TABLE IF NOT EXISTS __orch__.ingest_loads (
    load_id VARCHAR PRIMARY KEY,
    source VARCHAR,
    dataset VARCHAR,
    write_disposition VARCHAR,   -- 'append' | 'replace' | 'merge'
    tables_written INTEGER,
    rows_inserted BIGINT,
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    status VARCHAR,              -- 'success' | 'failed'
    error_message VARCHAR
);
-- No DEFAULT clauses here on purpose: every write sets these explicitly, and
-- an ALTER carrying a default expression is what DuckDB struggles to replay
-- from an unclean WAL.
ALTER TABLE __orch__.ingest_loads ADD COLUMN IF NOT EXISTS rows_deleted BIGINT;
ALTER TABLE __orch__.ingest_loads ADD COLUMN IF NOT EXISTS source_kind VARCHAR;
ALTER TABLE __orch__.ingest_loads ADD COLUMN IF NOT EXISTS truncated BOOLEAN;

-- Resume state for sources that hand out a cursor instead of a time window.
-- Time-windowed sources use the existing interval tracking instead; the two
-- never both own the same resource.
CREATE TABLE IF NOT EXISTS __orch__.ingest_state (
    source VARCHAR,
    resource VARCHAR,
    cursor_value VARCHAR,
    cursor_kind VARCHAR,         -- 'cursor' | 'page' | 'offset' | 'link'
    last_load_id VARCHAR,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (source, resource)
);

-- One row per HTTP request made by an ingest. Kept so a partial fetch can be
-- explained after the fact.
CREATE TABLE IF NOT EXISTS __orch__.ingest_fetches (
    load_id VARCHAR,
    page INTEGER,
    url VARCHAR,
    http_status INTEGER,
    bytes BIGINT,
    records BIGINT,
    file_path VARCHAR,
    fetched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
)";

static void EnsureOrchSchema(Connection &con) {
	// Several pragmas (orch_*_health, orch_asset_partitions_calendar, etc.)
	// emit `to_json(list(...))` which lives in the json extension. It ships
	// bundled with DuckDB but is not auto-loaded in `-unsigned` sessions, so
	// load it explicitly here. Cheap (~no-op after first call).
	con.Query("INSTALL json; LOAD json;");
	auto r = con.Query(kOrchSchemaSql);
	if (r->HasError()) {
		throw InvalidInputException("orch schema setup failed: " + r->GetError());
	}
}

static void OrchInitPragma(ClientContext &context, const FunctionParameters &parameters) {
	Connection con(*context.db);
	EnsureOrchSchema(con);
}

// ========================================================================
// PRAGMA: orch_register — load directory, INSERT into __orch__.tasks
// ========================================================================

namespace yyjson_ns = duckdb_yyjson;
using duckdb_yyjson::unsafe_yyjson_get_next;
using duckdb_yyjson::yyjson_arr_get_first;
using duckdb_yyjson::yyjson_arr_size;

static string SqlEscape(const string &s) {
	string out;
	out.reserve(s.size() + 2);
	out += '\'';
	for (char c : s) {
		if (c == '\'') {
			out += "''";
		} else {
			out += c;
		}
	}
	out += '\'';
	return out;
}

static string SqlArrayLiteral(yyjson_ns::yyjson_val *arr) {
	if (!arr || !yyjson_ns::yyjson_is_arr(arr)) {
		return "[]::VARCHAR[]";
	}
	std::ostringstream oss;
	oss << "[";
	size_t idx, max;
	yyjson_ns::yyjson_val *v;
	bool first = true;
	yyjson_arr_foreach(arr, idx, max, v) {
		if (!first) oss << ",";
		first = false;
		const char *s = yyjson_ns::yyjson_get_str(v);
		oss << SqlEscape(s ? string(s) : string());
	}
	oss << "]::VARCHAR[]";
	return oss.str();
}

// Phase 13: compute the canonical code_version (FNV-1a 64-bit hex) for a SQL
// body via the Rust shim, so the Asset row reflects a stable fingerprint of
// the task definition. Returns empty string on Rust-side failure.
static string ComputeCodeVersion(const string &sql_body) {
	bool ok = false;
	auto v = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_sql_code_version(
		        reinterpret_cast<const uint8_t *>(sql_body.c_str()), sql_body.size(), op, ol);
	        },
	    ok);
	return ok ? v : string();
}

static void OrchRegisterPragma(ClientContext &context, const FunctionParameters &parameters) {
	if (parameters.values.empty()) {
		throw InvalidInputException("orch_register requires a directory path");
	}
	string path = parameters.values[0].GetValue<string>();
	Connection user_con(*context.db);
	EnsureOrchSchema(user_con);

	bool ok = false;
	auto json = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_load_directory(reinterpret_cast<const uint8_t *>(path.c_str()),
		                                path.size(), op, ol);
	        },
	    ok);
	if (!ok) {
		throw InvalidInputException("orch_register failed: " + json);
	}

	auto doc = yyjson_ns::yyjson_read(json.c_str(), json.size(), 0);
	if (!doc) {
		throw InvalidInputException("orch_register: invalid JSON from Rust");
	}
	auto root = yyjson_ns::yyjson_doc_get_root(doc);
	auto tasks = yyjson_ns::yyjson_obj_get(root, "tasks");

	std::ostringstream sql;
	sql << "DELETE FROM __orch__.tasks WHERE file_path LIKE "
	    << SqlEscape(path + "%") << ";\n";

	if (tasks && yyjson_ns::yyjson_is_arr(tasks)) {
		size_t idx, max;
		yyjson_ns::yyjson_val *t;
		yyjson_arr_foreach(tasks, idx, max, t) {
			auto get_str = [&](const char *k) -> string {
				auto v = yyjson_ns::yyjson_obj_get(t, k);
				if (!v || !yyjson_ns::yyjson_is_str(v)) return string();
				return string(yyjson_ns::yyjson_get_str(v));
			};
			auto get_int = [&](const char *k) -> int64_t {
				auto v = yyjson_ns::yyjson_obj_get(t, k);
				if (!v) return 0;
				if (yyjson_ns::yyjson_is_int(v)) return yyjson_ns::yyjson_get_int(v);
				if (yyjson_ns::yyjson_is_uint(v)) return (int64_t)yyjson_ns::yyjson_get_uint(v);
				return 0;
			};

			string name = get_str("name");
			if (name.empty()) continue;

			// Phase 14: serialize partitions + params back to JSON for
			// storage on __orch__.tasks. The Rust side already shaped them
			// inside the task JSON; we extract the sub-object and re-emit
			// it so RunSingleTask can rehydrate at execution time.
			auto get_sub_json = [&](const char *k) -> string {
				auto v = yyjson_ns::yyjson_obj_get(t, k);
				if (!v || yyjson_ns::yyjson_is_null(v)) return string();
				size_t l = 0;
				char *raw = yyjson_ns::yyjson_val_write(v, 0, &l);
				string out = raw ? string(raw, l) : string();
				free(raw);
				return out;
			};
			string partitions_json = get_sub_json("partitions");
			string params_json = get_sub_json("params");

			sql << "INSERT OR REPLACE INTO __orch__.tasks "
			    << "(name, description, owner, sql, inputs, outputs, depends_on, schedule_cron, "
			    << "retries, timeout_seconds, incremental_by, tags, file_path, "
			    << "partitions_json, params_json) VALUES ("
			    << SqlEscape(name) << ", "
			    << SqlEscape(get_str("description")) << ", "
			    << SqlEscape(get_str("owner")) << ", "
			    << SqlEscape(get_str("sql")) << ", "
			    << SqlArrayLiteral(yyjson_ns::yyjson_obj_get(t, "inputs")) << ", "
			    << SqlArrayLiteral(yyjson_ns::yyjson_obj_get(t, "outputs")) << ", "
			    << SqlArrayLiteral(yyjson_ns::yyjson_obj_get(t, "depends_on")) << ", "
			    << SqlEscape(get_str("schedule")) << ", "
			    << get_int("retries") << ", ";

			auto timeout_v = yyjson_ns::yyjson_obj_get(t, "timeout_seconds");
			if (timeout_v && (yyjson_ns::yyjson_is_int(timeout_v) || yyjson_ns::yyjson_is_uint(timeout_v))) {
				sql << get_int("timeout_seconds");
			} else {
				sql << "NULL";
			}
			sql << ", " << SqlEscape(get_str("incremental_by")) << ", "
			    << SqlArrayLiteral(yyjson_ns::yyjson_obj_get(t, "tags")) << ", "
			    << SqlEscape(get_str("file_path")) << ", "
			    << (partitions_json.empty() || partitions_json == "null"
			            ? string("NULL")
			            : SqlEscape(partitions_json))
			    << ", "
			    << (params_json.empty() || params_json == "null"
			            ? string("NULL")
			            : SqlEscape(params_json))
			    << ");\n";

			// Save tests
			sql << "DELETE FROM __orch__.tests WHERE task_name = " << SqlEscape(name) << ";\n";
			auto tests = yyjson_ns::yyjson_obj_get(t, "tests");
			if (tests && yyjson_ns::yyjson_is_arr(tests)) {
				size_t tidx, tmax;
				yyjson_ns::yyjson_val *tv;
				int counter = 0;
				yyjson_arr_foreach(tests, tidx, tmax, tv) {
					auto q = yyjson_ns::yyjson_obj_get(tv, "query");
					auto a = yyjson_ns::yyjson_obj_get(tv, "assertion");
					if (!q || !a) continue;
					sql << "INSERT INTO __orch__.tests (task_name, test_idx, query, assertion) VALUES ("
					    << SqlEscape(name) << ", " << counter << ", "
					    << SqlEscape(yyjson_ns::yyjson_get_str(q) ? yyjson_ns::yyjson_get_str(q) : "")
					    << ", "
					    << SqlEscape(yyjson_ns::yyjson_get_str(a) ? yyjson_ns::yyjson_get_str(a) : "")
					    << ");\n";
					counter++;
				}
			}

			// ----------------------------------------------------------
			// Phase 13: Asset auto-population.
			// If the task carries an explicit `@asset` header, upsert one
			// Asset row. Otherwise, fall back to `@outputs`: one Asset row
			// per output table (kind='table'), preserving Phase 0-9
			// behavior as a zero-config default.
			// ----------------------------------------------------------
			string task_sql = get_str("sql");
			string code_version = ComputeCodeVersion(task_sql);
			string task_desc = get_str("description");
			string task_owner = get_str("owner");
			string asset_name = get_str("asset_name");
			string asset_kind = get_str("asset_kind");
			string asset_group = get_str("asset_group");
			string asset_owner = get_str("asset_owner");
			string asset_desc = get_str("asset_description");
			auto asset_tags_json = yyjson_ns::yyjson_obj_get(t, "asset_tags");
			auto outputs_json = yyjson_ns::yyjson_obj_get(t, "outputs");

			// Phase 15: AutomationCondition + @target_lag. Rust pre-computes
			// the canonical DSL string (`automation_dsl`) on Task so the C++
			// side can write it straight to assets.automation_condition with
			// no extra round-trip; `target_lag_seconds` is a plain integer.
			string automation_dsl = get_str("automation_dsl");
			int64_t target_lag = 0;
			bool target_lag_set = false;
			{
				auto tlv = yyjson_ns::yyjson_obj_get(t, "target_lag_seconds");
				if (tlv && !yyjson_ns::yyjson_is_null(tlv)) {
					if (yyjson_ns::yyjson_is_int(tlv)) {
						target_lag = yyjson_ns::yyjson_get_int(tlv);
						target_lag_set = true;
					} else if (yyjson_ns::yyjson_is_uint(tlv)) {
						target_lag = (int64_t)yyjson_ns::yyjson_get_uint(tlv);
						target_lag_set = true;
					}
				}
			}

			// Phase 16: `-- @freshness max_lag=<duration>` value (seconds).
			// Stored on __orch__.assets.freshness_lag_seconds. NULL => no
			// freshness policy, in which case `freshness_violated()` always
			// returns false.
			int64_t freshness_lag = 0;
			bool freshness_lag_set = false;
			{
				auto fv = yyjson_ns::yyjson_obj_get(t, "freshness_lag_seconds");
				if (fv && !yyjson_ns::yyjson_is_null(fv)) {
					if (yyjson_ns::yyjson_is_int(fv)) {
						freshness_lag = yyjson_ns::yyjson_get_int(fv);
						freshness_lag_set = true;
					} else if (yyjson_ns::yyjson_is_uint(fv)) {
						freshness_lag = (int64_t)yyjson_ns::yyjson_get_uint(fv);
						freshness_lag_set = true;
					}
				}
			}

			// Phase 18: interval tracking config. `interval_unit` is derived
			// Rust-side from the first on_interval() atom in the automation
			// AST; `interval_start_ts` comes from `@interval_start`;
			// `lookback` from `@lookback`; `allow_partials` from
			// `@allow_partials`.
			string interval_unit = get_str("interval_unit");
			int64_t interval_start_ts = 0;
			bool interval_start_set = false;
			{
				auto iv = yyjson_ns::yyjson_obj_get(t, "interval_start_ts");
				if (iv && !yyjson_ns::yyjson_is_null(iv)) {
					if (yyjson_ns::yyjson_is_int(iv)) {
						interval_start_ts = yyjson_ns::yyjson_get_int(iv);
						interval_start_set = true;
					} else if (yyjson_ns::yyjson_is_uint(iv)) {
						interval_start_ts = (int64_t)yyjson_ns::yyjson_get_uint(iv);
						interval_start_set = true;
					}
				}
			}
			int64_t lookback = 0;
			{
				auto lv = yyjson_ns::yyjson_obj_get(t, "lookback");
				if (lv && !yyjson_ns::yyjson_is_null(lv)) {
					if (yyjson_ns::yyjson_is_int(lv)) {
						lookback = yyjson_ns::yyjson_get_int(lv);
					} else if (yyjson_ns::yyjson_is_uint(lv)) {
						lookback = (int64_t)yyjson_ns::yyjson_get_uint(lv);
					}
				}
			}
			bool allow_partials = false;
			{
				auto av = yyjson_ns::yyjson_obj_get(t, "allow_partials");
				if (av && yyjson_ns::yyjson_is_bool(av)) {
					allow_partials = yyjson_ns::yyjson_get_bool(av);
				}
			}

			// Phase 16: per-asset check severity. NULL/empty => 'error'.
			string check_severity = get_str("check_severity");
			if (check_severity.empty()) check_severity = "error";
			// Checks array — promoted into __orch__.asset_checks after the
			// primary asset is known (down below).
			auto checks_json = yyjson_ns::yyjson_obj_get(t, "checks");

			// Helper to render the upsert for one Asset row. Re-registering a
			// task UPDATEs the row (preserves created_at via DO UPDATE).
			//
			// Phase 15: the upsert now also writes automation_condition and
			// target_lag_seconds when set on the task. ON CONFLICT clears
			// these columns on re-registration if the headers have been
			// dropped, so the source SQL is the source of truth.
			auto emit_asset_upsert = [&](const string &a_name,
			                              const string &a_kind,
			                              const string &a_group,
			                              const string &a_owner,
			                              const string &a_desc,
			                              const string &tags_literal) {
				string automation_lit = automation_dsl.empty()
				                            ? string("NULL")
				                            : SqlEscape(automation_dsl);
				string target_lag_lit = target_lag_set
				                            ? std::to_string(target_lag)
				                            : string("NULL");
				// Phase 16: also write freshness_lag_seconds. Re-registering
				// without `@freshness` clears the column so the source SQL
				// stays authoritative (mirrors automation_condition behavior).
				string freshness_lit = freshness_lag_set
				                           ? std::to_string(freshness_lag)
				                           : string("NULL");
				// Phase 18: interval tracking columns. Cleared on
				// re-registration when the headers are dropped, so the
				// source SQL stays authoritative (same contract as
				// automation_condition).
				string interval_unit_lit = interval_unit.empty()
				                               ? string("NULL")
				                               : SqlEscape(interval_unit);
				string interval_start_lit = interval_start_set
				                                ? std::to_string(interval_start_ts)
				                                : string("NULL");
				sql << "INSERT INTO __orch__.assets "
				    << "(name, kind, location, group_name, owner, description, "
				    << "code_version, defined_by_task, tags, "
				    << "automation_condition, target_lag_seconds, "
				    << "freshness_lag_seconds, interval_unit, interval_start_ts, "
				    << "lookback, allow_partials) VALUES ("
				    << SqlEscape(a_name) << ", "
				    << SqlEscape(a_kind) << ", "
				    << "NULL, "
				    << (a_group.empty() ? string("NULL") : SqlEscape(a_group)) << ", "
				    << (a_owner.empty() ? string("NULL") : SqlEscape(a_owner)) << ", "
				    << (a_desc.empty() ? string("NULL") : SqlEscape(a_desc)) << ", "
				    << SqlEscape(code_version) << ", "
				    << SqlEscape(name) << ", "
				    << tags_literal << ", "
				    << automation_lit << ", "
				    << target_lag_lit << ", "
				    << freshness_lit << ", "
				    << interval_unit_lit << ", "
				    << interval_start_lit << ", "
				    << lookback << ", "
				    << (allow_partials ? "true" : "false")
				    << ") ON CONFLICT (name) DO UPDATE SET "
				    << "kind=EXCLUDED.kind, "
				    << "group_name=EXCLUDED.group_name, "
				    << "owner=EXCLUDED.owner, "
				    << "description=EXCLUDED.description, "
				    << "code_version=EXCLUDED.code_version, "
				    << "defined_by_task=EXCLUDED.defined_by_task, "
				    << "tags=EXCLUDED.tags, "
				    << "automation_condition=EXCLUDED.automation_condition, "
				    << "target_lag_seconds=EXCLUDED.target_lag_seconds, "
				    << "freshness_lag_seconds=EXCLUDED.freshness_lag_seconds, "
				    << "interval_unit=EXCLUDED.interval_unit, "
				    << "interval_start_ts=EXCLUDED.interval_start_ts, "
				    << "lookback=EXCLUDED.lookback, "
				    << "allow_partials=EXCLUDED.allow_partials;\n";
			};

			// Determine the "primary asset" for this task so Phase 14 can
			// expand partition keys against it. Mirrors the asset upsert
			// fan-out: explicit `@asset name=...` wins, else the first
			// `@outputs` entry.
			string primary_asset;
			if (!asset_name.empty()) {
				string kind = asset_kind.empty() ? string("table") : asset_kind;
				string owner = asset_owner.empty() ? task_owner : asset_owner;
				string desc = asset_desc.empty() ? task_desc : asset_desc;
				string tags_lit = SqlArrayLiteral(asset_tags_json);
				emit_asset_upsert(asset_name, kind, asset_group, owner, desc, tags_lit);
				primary_asset = asset_name;
			} else if (outputs_json && yyjson_ns::yyjson_is_arr(outputs_json)) {
				// Backward-compat: each @outputs entry becomes its own Asset.
				size_t oidx, omax;
				yyjson_ns::yyjson_val *ov;
				yyjson_arr_foreach(outputs_json, oidx, omax, ov) {
					const char *s = yyjson_ns::yyjson_get_str(ov);
					if (!s || !*s) continue;
					string out_name(s);
					string tags_lit = SqlArrayLiteral(asset_tags_json);
					emit_asset_upsert(out_name, string("table"), asset_group,
					                   task_owner, task_desc, tags_lit);
					if (primary_asset.empty()) primary_asset = out_name;
				}
			}

			// Phase 16: promote `task.checks` into __orch__.asset_checks for
			// the primary asset. Re-registration is the source of truth: drop
			// every existing check on this asset, then re-insert from the
			// header bundle. The legacy `__orch__.tests` table is still
			// populated by the @test branch above for back-compat with
			// `PRAGMA orch_test`.
			if (!primary_asset.empty()) {
				sql << "DELETE FROM __orch__.asset_checks WHERE asset_name = "
				    << SqlEscape(primary_asset) << ";\n";
				if (checks_json && yyjson_ns::yyjson_is_arr(checks_json)) {
					size_t cidx, cmax;
					yyjson_ns::yyjson_val *cv;
					yyjson_arr_foreach(checks_json, cidx, cmax, cv) {
						auto cnv = yyjson_ns::yyjson_obj_get(cv, "name");
						auto csv = yyjson_ns::yyjson_obj_get(cv, "sql");
						auto ctv = yyjson_ns::yyjson_obj_get(cv, "expect_type");
						auto cvv = yyjson_ns::yyjson_obj_get(cv, "expect_value");
						const char *cn = cnv ? yyjson_ns::yyjson_get_str(cnv) : nullptr;
						const char *cs = csv ? yyjson_ns::yyjson_get_str(csv) : nullptr;
						const char *ct = ctv ? yyjson_ns::yyjson_get_str(ctv) : "eq";
						const char *cval = cvv ? yyjson_ns::yyjson_get_str(cvv) : "";
						if (!cn || !cs) continue;
						sql << "INSERT INTO __orch__.asset_checks "
						    << "(asset_name, check_name, sql, expect_type, expect_value, severity) "
						    << "VALUES ("
						    << SqlEscape(primary_asset) << ", "
						    << SqlEscape(string(cn)) << ", "
						    << SqlEscape(string(cs)) << ", "
						    << SqlEscape(string(ct ? ct : "eq")) << ", "
						    << SqlEscape(string(cval ? cval : "")) << ", "
						    << SqlEscape(check_severity)
						    << ") ON CONFLICT (asset_name, check_name) DO UPDATE SET "
						    << "sql=EXCLUDED.sql, expect_type=EXCLUDED.expect_type, "
						    << "expect_value=EXCLUDED.expect_value, severity=EXCLUDED.severity;\n";
					}
				}
			}

			// Phase 14: if the task is partitioned and has at least one
			// asset, expand the partition definition into concrete keys
			// and INSERT OR IGNORE them into __orch__.asset_partitions.
			// Re-registration is idempotent on (asset_name, partition_key).
			if (!primary_asset.empty() && !partitions_json.empty() &&
			    partitions_json != "null") {
				bool exp_ok = false;
				auto rows_json = CallRustString(
				    [&](uint8_t **op, size_t *ol) {
					    return orch_partition_expand(
					        reinterpret_cast<const uint8_t *>(partitions_json.c_str()),
					        partitions_json.size(), nullptr, 0, op, ol);
				        },
				    exp_ok);
				if (exp_ok) {
					auto rdoc = yyjson_ns::yyjson_read(rows_json.c_str(), rows_json.size(), 0);
					if (rdoc) {
						auto rroot = yyjson_ns::yyjson_doc_get_root(rdoc);
						if (rroot && yyjson_ns::yyjson_is_arr(rroot)) {
							size_t ridx, rmax;
							yyjson_ns::yyjson_val *r;
							yyjson_arr_foreach(rroot, ridx, rmax, r) {
								auto kv = yyjson_ns::yyjson_obj_get(r, "key");
								auto dv = yyjson_ns::yyjson_obj_get(r, "dimension_values");
								const char *ks = kv ? yyjson_ns::yyjson_get_str(kv) : nullptr;
								if (!ks) continue;
								// Re-emit dimension_values as a JSON string.
								string dim_str;
								if (dv) {
									auto *mut = yyjson_ns::yyjson_val_mut_copy(nullptr, dv);
									if (mut) {
										size_t l = 0;
										char *raw =
										    yyjson_ns::yyjson_mut_val_write(mut, 0, &l);
										if (raw) {
											dim_str = string(raw, l);
											free(raw);
										}
									}
								}
								sql << "INSERT OR IGNORE INTO __orch__.asset_partitions "
								    << "(asset_name, partition_key, dimension_values) VALUES ("
								    << SqlEscape(primary_asset) << ", "
								    << SqlEscape(string(ks)) << ", "
								    << (dim_str.empty() ? string("NULL") : SqlEscape(dim_str))
								    << ");\n";
							}
						}
						yyjson_ns::yyjson_doc_free(rdoc);
					}
				}
			}
		}
	}
	yyjson_ns::yyjson_doc_free(doc);

	// Execute all the generated INSERT/DELETE statements directly.
	auto exec_result = user_con.Query(sql.str());
	if (exec_result->HasError()) {
		throw InvalidInputException("orch_register exec failed: " + exec_result->GetError());
	}

	// Phase 15 fix: populate __orch__.asset_edges from declared task
	// inputs/outputs at register time too — not only post-run. The
	// Automation Sensor's upstream lookup uses asset_edges, and it would
	// otherwise see no upstream for a fresh downstream Asset until that
	// downstream itself runs (chicken-and-egg). Only Asset-to-Asset edges
	// land; anonymous source tables (e.g. raw.*) are filtered out.
	user_con.Query(
	    "INSERT OR IGNORE INTO __orch__.asset_edges "
	    "(upstream_asset, downstream_asset, via_task, edge_type) "
	    "SELECT i.input, o.output, t.name, 'declared' "
	    "FROM __orch__.tasks t, "
	    "     UNNEST(t.inputs)  AS i(input), "
	    "     UNNEST(t.outputs) AS o(output) "
	    "WHERE EXISTS (SELECT 1 FROM __orch__.assets a WHERE a.name = i.input) "
	    "  AND EXISTS (SELECT 1 FROM __orch__.assets a WHERE a.name = o.output);");
}

// ========================================================================
// PRAGMA: orch_run — execute all registered tasks in DAG order
// ========================================================================

static string IsoNow() {
	auto now = std::chrono::system_clock::now();
	auto t = std::chrono::system_clock::to_time_t(now);
	auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()) % 1000;
	std::tm tm;
#ifdef _WIN32
	gmtime_s(&tm, &t);
#else
	gmtime_r(&t, &tm);
#endif
	char buf[32];
	std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S", &tm);
	std::ostringstream s;
	s << buf << "." << std::setfill('0') << std::setw(3) << ms.count() << "Z";
	return s.str();
}

// Encode a string for JSON (escape quotes, control chars).
static string JsonEscape(const string &s) {
	std::ostringstream o;
	o << '"';
	for (char c : s) {
		switch (c) {
			case '"': o << "\\\""; break;
			case '\\': o << "\\\\"; break;
			case '\n': o << "\\n"; break;
			case '\r': o << "\\r"; break;
			case '\t': o << "\\t"; break;
			default:
				if (static_cast<unsigned char>(c) < 0x20) {
					o << "\\u" << std::hex << std::setw(4) << std::setfill('0') << (int)c << std::dec;
				} else {
					o << c;
				}
		}
	}
	o << '"';
	return o.str();
}

// Render a Value of type VARCHAR[] as a JSON array literal.
static string ListValueToJson(const Value &v) {
	if (v.IsNull()) return "[]";
	auto &children = ListValue::GetChildren(v);
	std::ostringstream o;
	o << "[";
	bool first = true;
	for (auto &c : children) {
		if (!first) o << ",";
		first = false;
		o << JsonEscape(c.ToString());
	}
	o << "]";
	return o.str();
}

// Build a JSON array of tasks from the __orch__.tasks table for Rust DAG building.
static string TasksToJson(Connection &con) {
	auto result = con.Query(
	    "SELECT name, sql, inputs, outputs, depends_on, retries, incremental_by "
	    "FROM __orch__.tasks");
	if (result->HasError()) {
		throw InvalidInputException("failed to read __orch__.tasks: " + result->GetError());
	}
	std::ostringstream oss;
	oss << "[";
	bool first = true;
	for (idx_t i = 0; i < result->RowCount(); i++) {
		if (!first) oss << ",";
		first = false;
		auto retries_v = result->Collection().GetValue(5, i);
		auto incr_v = result->Collection().GetValue(6, i);
		oss << "{"
		    << "\"name\":" << JsonEscape(result->Collection().GetValue(0, i).ToString())
		    << ",\"sql\":" << JsonEscape(result->Collection().GetValue(1, i).ToString())
		    << ",\"inputs\":" << ListValueToJson(result->Collection().GetValue(2, i))
		    << ",\"outputs\":" << ListValueToJson(result->Collection().GetValue(3, i))
		    << ",\"depends_on\":" << ListValueToJson(result->Collection().GetValue(4, i))
		    << ",\"retries\":" << (retries_v.IsNull() ? 0 : retries_v.GetValue<int32_t>())
		    << ",\"incremental_by\":"
		    << (incr_v.IsNull() ? "null" : JsonEscape(incr_v.ToString()))
		    << "}";
	}
	oss << "]";
	return oss.str();
}

struct TaskRow {
	string name;
	string sql;
	int retries = 0;
	string incremental_by;
	std::vector<string> tests; // [query, assertion, query, assertion, ...]
	// Phase 14: hydrated from __orch__.tasks. Both NULL/empty when the task
	// is unpartitioned / declares no @param headers.
	string partitions_json;
	string params_json;
};

static std::vector<TaskRow> LoadTaskRows(Connection &con) {
	auto result = con.Query(
	    "SELECT name, sql, retries, incremental_by, partitions_json, params_json "
	    "FROM __orch__.tasks");
	if (result->HasError()) {
		throw InvalidInputException("failed: " + result->GetError());
	}
	std::vector<TaskRow> out;
	for (idx_t i = 0; i < result->RowCount(); i++) {
		TaskRow r;
		r.name = result->Collection().GetValue(0, i).ToString();
		r.sql = result->Collection().GetValue(1, i).ToString();
		auto rv = result->Collection().GetValue(2, i);
		r.retries = rv.IsNull() ? 0 : rv.GetValue<int32_t>();
		auto iv = result->Collection().GetValue(3, i);
		r.incremental_by = iv.IsNull() ? string() : iv.ToString();
		auto pv = result->Collection().GetValue(4, i);
		r.partitions_json = pv.IsNull() ? string() : pv.ToString();
		auto pmv = result->Collection().GetValue(5, i);
		r.params_json = pmv.IsNull() ? string() : pmv.ToString();
		out.push_back(std::move(r));
	}
	return out;
}

// Look up last successful last_processed_at for a task. Returns "1970-01-01 00:00:00" if none.
static string LookupLastProcessedAt(Connection &con, const string &task_name) {
	std::ostringstream q;
	q << "SELECT COALESCE(max(last_processed_at), TIMESTAMP '1970-01-01 00:00:00')::VARCHAR "
	  << "FROM __orch__.runs WHERE task_name = " << SqlEscape(task_name)
	  << " AND status = 'success'";
	auto r = con.Query(q.str());
	if (r->HasError() || r->RowCount() == 0) return "1970-01-01 00:00:00";
	auto v = r->Collection().GetValue(0, 0);
	return v.IsNull() ? "1970-01-01 00:00:00" : v.ToString();
}

// Run @test queries for a task. Returns empty string on success, error message on failure.
static string RunTaskTests(Connection &con, const string &task_name) {
	auto r = con.Query(
	    "SELECT tests FROM __orch__.tasks WHERE name = " + SqlEscape(task_name));
	if (r->HasError() || r->RowCount() == 0) return "";
	// Tests stored as JSON array of {query, assertion} objects via separate column.
	// MVP: tests are stored as serialized JSON in a VARCHAR column.
	// For Phase 7 we just skip this — actual test execution is in OrchTestPragma.
	return "";
}

// Phase 14: helper that bridges a Rust-side ParamType token to a DuckDB
// Value. The Value::FromString equivalents would also work but going via
// LogicalType keeps us explicit about coercion failures.
static Value CoerceParam(const string &raw, const string &ty_token) {
	try {
		if (ty_token == "Date") return Value::DATE(Date::FromString(raw));
		if (ty_token == "Timestamp") {
			return Value::TIMESTAMP(Timestamp::FromString(raw, false));
		}
		if (ty_token == "Integer") return Value::INTEGER((int32_t)std::stoll(raw));
		if (ty_token == "BigInt") return Value::BIGINT((int64_t)std::stoll(raw));
		if (ty_token == "Double") return Value::DOUBLE(std::stod(raw));
		if (ty_token == "Boolean") {
			string l = raw;
			std::transform(l.begin(), l.end(), l.begin(),
			               [](unsigned char c) { return std::tolower(c); });
			return Value::BOOLEAN(l == "true" || l == "1");
		}
	} catch (...) {
		// Fall through to VARCHAR (DuckDB will cast at execute time).
	}
	return Value(raw);
}

// Phase 14: build the parameter map for PREPARE binding. Sources values
// from `bound_params` (typically `{partition_key: "2026-05-17"}`). Returns
// a name→Value map keyed by declared ParamSpec.name; declared params with
// no provided value are skipped (DuckDB will fail prepare if SQL truly
// needs them).
static unordered_map<string, Value>
BuildParamValues(const string &params_json,
                 const std::map<string, string> &bound_params) {
	unordered_map<string, Value> out;
	if (params_json.empty() || params_json == "null") {
		return out;
	}
	auto doc = yyjson_ns::yyjson_read(params_json.c_str(), params_json.size(), 0);
	if (!doc) return out;
	auto root = yyjson_ns::yyjson_doc_get_root(doc);
	if (root && yyjson_ns::yyjson_is_arr(root)) {
		size_t i, m;
		yyjson_ns::yyjson_val *p;
		yyjson_arr_foreach(root, i, m, p) {
			auto nv = yyjson_ns::yyjson_obj_get(p, "name");
			auto tv = yyjson_ns::yyjson_obj_get(p, "ty");
			const char *ns = nv ? yyjson_ns::yyjson_get_str(nv) : nullptr;
			const char *ts = tv ? yyjson_ns::yyjson_get_str(tv) : "Varchar";
			if (!ns) continue;
			auto it = bound_params.find(string(ns));
			if (it == bound_params.end()) continue;
			out.emplace(string(ns), CoerceParam(it->second, string(ts ? ts : "Varchar")));
		}
	}
	yyjson_ns::yyjson_doc_free(doc);
	return out;
}

// Phase 16: outcome of one asset-check execution. Declared here (rather
// than next to RunChecksForAsset below) so RunSingleTask can iterate the
// vector returned by the helper. The helper definition itself stays in
// the Phase 16 section to keep all check-related code colocated.
struct CheckResult {
	string check_name;
	string status;       // 'pass' | 'fail'
	string actual_value;
	string expected;     // human-readable expect_type + expect_value
	string severity;
	string reason;
};
static std::vector<CheckResult>
RunChecksForAsset(Connection &con, const string &asset_name, const string &run_id);

// Run a single task in `con`. Updates state tables and emits OL events.
// `partition_key` is `__default__` for unpartitioned tasks and a concrete
// key (e.g. `2026-05-17`, `2026-05-17|jp`) for partitioned runs. When set
// to a non-default value AND the task carries `params`, the SQL is run via
// `PREPARE`+bind so `$partition_key` / `$partition_<dim>` resolve natively.
// Returns true on success, false on failure.
// Phase 18: epoch seconds → "YYYY-MM-DD HH:MM:SS" (UTC) for interval
// template vars.
static string IsoFromEpochUtc(int64_t ts) {
	time_t t = (time_t)ts;
	struct tm tmv;
#ifdef _WIN32
	gmtime_s(&tmv, &t);
#else
	gmtime_r(&t, &tmv);
#endif
	char buf[32];
	strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &tmv);
	return string(buf);
}

// `interval_start` / `interval_end` (epoch seconds, half-open) are set by the
// Phase 18 sensor when the run covers an on_interval() gap; -1 = not an
// interval run. They surface in task SQL as `${interval_start}` /
// `${interval_end}` (ISO UTC) and `${interval_start_ts}` /
// `${interval_end_ts}` (epoch seconds) template vars.
static bool RunSingleTask(Connection &con, const TaskRow &task, const string &pipeline_run_id,
                          const string &tasks_json,
                          const string &partition_key = "__default__",
                          int64_t interval_start = -1, int64_t interval_end = -1) {
	auto run_uuid = con.Query("SELECT uuid()::VARCHAR")->Collection().GetValue(0, 0).ToString();
	string started = IsoNow();

	// Phase 9 + DuckLake: lookup task inputs/outputs and resolve per-dataset namespace
	// (uses Catalog::GetAttached().tags["data_path"] when available).
	std::vector<OlDataset> task_inputs, task_outputs;
	{
		auto tr = con.Query("SELECT inputs, outputs FROM __orch__.tasks WHERE name = " +
		                    SqlEscape(task.name));
		if (!tr->HasError() && tr->RowCount() > 0) {
			auto iv = tr->Collection().GetValue(0, 0);
			auto ov = tr->Collection().GetValue(1, 0);
			if (!iv.IsNull()) {
				for (auto &c : ListValue::GetChildren(iv)) {
					string nm = c.ToString();
					task_inputs.push_back({ResolveDatasetNamespace(*con.context, nm), nm});
				}
			}
			if (!ov.IsNull()) {
				for (auto &c : ListValue::GetChildren(ov)) {
					string nm = c.ToString();
					task_outputs.push_back({ResolveDatasetNamespace(*con.context, nm), nm});
				}
			}
		}
	}
	EmitOlEvent(OlEventJson("START", started, run_uuid, pipeline_run_id, g_orch_namespace,
	                         task.name, task_inputs, task_outputs, ""));

	string sql_to_run = task.sql;
	string last_at = LookupLastProcessedAt(con, task.name);
	string now_ts;
	{
		auto nr = con.Query("SELECT current_timestamp::VARCHAR");
		now_ts = nr->Collection().GetValue(0, 0).ToString();
	}
	std::ostringstream vars;
	vars << "{\"last_processed_at\":" << JsonEscape(last_at) << ",\"now\":" << JsonEscape(now_ts)
	     << ",\"run_id\":" << JsonEscape(run_uuid) << "}";
	string vars_json = vars.str();
	bool sub_ok = false;
	auto substituted = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_substitute_vars(
		        reinterpret_cast<const uint8_t *>(task.sql.c_str()), task.sql.size(),
		        reinterpret_cast<const uint8_t *>(vars_json.c_str()), vars_json.size(), op, ol);
	        },
	    sub_ok);
	if (sub_ok) sql_to_run = substituted;

	// Phase 18: interval bounds for on_interval() runs. Plain `${var}`
	// substitution (same no-Jinja mechanism as `${asset}` in @check SQL):
	//   ${interval_start} / ${interval_end}       — quoted ISO UTC timestamp
	//                                               literal, ready for
	//                                               `WHERE ts >= ${interval_start}`
	//   ${interval_start_ts} / ${interval_end_ts} — bare epoch seconds
	if (interval_start >= 0 && interval_end > interval_start) {
		auto replace_var = [&](const string &needle, const string &val) {
			size_t pos = 0;
			while ((pos = sql_to_run.find(needle, pos)) != string::npos) {
				sql_to_run.replace(pos, needle.size(), val);
				pos += val.size();
			}
		};
		replace_var("${interval_start_ts}", std::to_string(interval_start));
		replace_var("${interval_end_ts}", std::to_string(interval_end));
		replace_var("${interval_start}", "'" + IsoFromEpochUtc(interval_start) + "'");
		replace_var("${interval_end}", "'" + IsoFromEpochUtc(interval_end) + "'");
	}

	// Phase 14: when running a specific partition, build the bind map for
	// `$partition_key` and (for Multi) `$partition_<dim>` placeholders so
	// the SQL is executed via DuckDB's PREPARE + bind path rather than
	// raw textual interpolation. Unpartitioned tasks (partition_key=
	// "__default__") fall through to the plain Query path, preserving
	// Phase 13 behaviour.
	std::map<string, string> bound;
	bool use_prepared = false;
	if (partition_key != "__default__" && !task.params_json.empty()) {
		use_prepared = true;
		bound["partition_key"] = partition_key;
		if (!task.partitions_json.empty() && task.partitions_json != "null") {
			bool split_ok = false;
			auto split_json = CallRustString(
			    [&](uint8_t **op, size_t *ol) {
				    return orch_partition_split_key(
				        reinterpret_cast<const uint8_t *>(task.partitions_json.c_str()),
				        task.partitions_json.size(),
				        reinterpret_cast<const uint8_t *>(partition_key.c_str()),
				        partition_key.size(), op, ol);
			        },
			    split_ok);
			if (split_ok) {
				auto sd = yyjson_ns::yyjson_read(split_json.c_str(), split_json.size(), 0);
				if (sd) {
					auto sroot = yyjson_ns::yyjson_doc_get_root(sd);
					if (sroot && yyjson_ns::yyjson_is_arr(sroot)) {
						size_t i, m;
						yyjson_ns::yyjson_val *p;
						yyjson_arr_foreach(sroot, i, m, p) {
							auto nv = yyjson_ns::yyjson_obj_get(p, "name");
							auto vv = yyjson_ns::yyjson_obj_get(p, "value");
							const char *ns = nv ? yyjson_ns::yyjson_get_str(nv) : nullptr;
							const char *vs = vv ? yyjson_ns::yyjson_get_str(vv) : nullptr;
							if (!ns || !vs) continue;
							// Both `partition_key` and dimensioned aliases
							// (e.g. `partition_date`, `partition_region`)
							// can appear in @param headers — bind whichever
							// the user declared.
							bound[string(ns)] = string(vs);
							bound[string("partition_") + string(ns)] = string(vs);
						}
					}
					yyjson_ns::yyjson_doc_free(sd);
				}
			}
		}
	}

	int retries_left = task.retries;
	int retry_count = 0;
	bool success = false;
	string error_msg;
	while (true) {
		bool ran_ok = false;
		string this_err;
		if (use_prepared) {
			// PREPARE supports only one statement, but task SQL often has
			// multiple (CREATE; DELETE; INSERT;). Split via DuckDB's parser
			// and prepare/execute each statement, binding the named params
			// only to statements that actually declare them.
			auto stmts = con.ExtractStatements(sql_to_run);
			auto values = BuildParamValues(task.params_json, bound);
			ran_ok = !stmts.empty();
			for (auto &stmt : stmts) {
				string one = stmt->query.substr(stmt->stmt_location.Start(), stmt->stmt_location.length);
				auto prepared = con.Prepare(one);
				if (prepared->HasError()) {
					this_err = prepared->GetError();
					ran_ok = false;
					break;
				}
				identifier_map_t<BoundParameterData> bind_map;
				for (auto &kv : values) {
					Identifier key(kv.first);
					if (prepared->GetNamedParameterMap().find(key) !=
					    prepared->GetNamedParameterMap().end()) {
						bind_map.emplace(std::move(key), BoundParameterData(kv.second));
					}
				}
				auto qres = prepared->Execute(bind_map);
				if (!qres || qres->HasError()) {
					this_err = qres ? qres->GetError() : "prepared execute returned null";
					ran_ok = false;
					break;
				}
			}
		} else {
			auto qres = con.Query(sql_to_run);
			if (!qres->HasError()) {
				ran_ok = true;
			} else {
				this_err = qres->GetError();
			}
		}
		if (ran_ok) {
			success = true;
			break;
		}
		error_msg = this_err;
		if (retries_left <= 0) break;
		retries_left--;
		retry_count++;
	}

	string finished = IsoNow();
	if (success) {
		string new_watermark;
		if (!task.incremental_by.empty()) {
			auto out_r = con.Query("SELECT outputs[1] FROM __orch__.tasks WHERE name = " +
			                        SqlEscape(task.name));
			if (!out_r->HasError() && out_r->RowCount() > 0 && !out_r->Collection().GetValue(0, 0).IsNull()) {
				string out_table = out_r->Collection().GetValue(0, 0).ToString();
				auto wm = con.Query("SELECT max(" + task.incremental_by + ")::VARCHAR FROM " +
				                     out_table);
				if (!wm->HasError() && wm->RowCount() > 0 && !wm->Collection().GetValue(0, 0).IsNull()) {
					new_watermark = wm->Collection().GetValue(0, 0).ToString();
				}
			}
		}
		std::ostringstream ins;
		ins << "INSERT INTO __orch__.runs (run_id, pipeline_run_id, task_name, started_at, "
		    << "finished_at, status, rows_count, retry_count, last_processed_at) VALUES ("
		    << SqlEscape(run_uuid) << ", " << SqlEscape(pipeline_run_id) << ", "
		    << SqlEscape(task.name) << ", '" << started << "', '" << finished
		    << "', 'success', 0, " << retry_count << ", "
		    << (new_watermark.empty() ? string("NULL") : ("'" + new_watermark + "'")) << ");";
		con.Query(ins.str());

		// Phase 13: record successful materialization for every Asset this
		// task produces. Sourced from __orch__.assets where defined_by_task
		// matches — covers both the explicit `@asset` row and the per-output
		// backward-compat fan-out from `@outputs`. Phase 14: partition_key
		// reflects the specific partition just run (defaults to
		// `__default__` for unpartitioned tasks).
		{
			std::ostringstream mat;
			mat << "INSERT OR IGNORE INTO __orch__.asset_materializations "
			    << "(asset_name, partition_key, materialized_at, run_id, rows, bytes, status) "
			    << "SELECT name, " << SqlEscape(partition_key)
			    << ", TIMESTAMP '" << finished << "', "
			    << "CAST(" << SqlEscape(run_uuid) << " AS UUID), NULL, NULL, 'success' "
			    << "FROM __orch__.assets WHERE defined_by_task = "
			    << SqlEscape(task.name) << ";";
			con.Query(mat.str());
		}

		// Phase 16: auto-run every declared check for each Asset this task
		// produces. A failure at severity='error' demotes the run to
		// 'failed' (and the matching asset_materializations rows too) so
		// the existing skip-propagation in OrchRunPragma treats the task
		// as having failed. severity='warn' only logs.
		{
			auto out_r = con.Query(
			    "SELECT name FROM __orch__.assets WHERE defined_by_task = " +
			    SqlEscape(task.name) + ";");
			std::vector<string> asset_names;
			if (!out_r->HasError()) {
				for (idx_t i = 0; i < out_r->RowCount(); i++) {
					asset_names.push_back(out_r->Collection().GetValue(0, i).ToString());
				}
			}
			bool any_error_failure = false;
			for (auto &an : asset_names) {
				auto results = RunChecksForAsset(con, an, run_uuid);
				for (auto &cr : results) {
					if (cr.status == "fail" && cr.severity == "error") {
						any_error_failure = true;
					}
				}
			}
			if (any_error_failure) {
				// Flip the run row and the just-inserted materialization
				// rows to 'failed' so the rest of the pipeline (skip
				// propagation, asset health) sees the check failure.
				std::ostringstream upd_run;
				upd_run << "UPDATE __orch__.runs SET status = 'failed', "
				        << "error_message = 'asset_check failure (severity=error)' "
				        << "WHERE run_id = " << SqlEscape(run_uuid) << ";";
				con.Query(upd_run.str());
				std::ostringstream upd_mat;
				upd_mat << "UPDATE __orch__.asset_materializations "
				        << "SET status = 'failed' "
				        << "WHERE run_id = CAST(" << SqlEscape(run_uuid) << " AS UUID);";
				con.Query(upd_mat.str());
				success = false;
				error_msg = "asset_check failure (severity=error)";
			}
		}
		// Phase 14 fix: populate __orch__.lineage_edges from each
		// successful run too, not just from OrchRunPragma's DAG-build path.
		// Partition-driven runs (OrchRunPartition/OrchBackfill) bypass the
		// DAG executor entirely, so without this they'd never produce
		// lineage edges (and therefore no asset_edges either).
		for (auto &out_ds : task_outputs) {
			string out_full = out_ds.name;  // OlDataset.name is the bare table name
			for (auto &in_ds : task_inputs) {
				string in_full = in_ds.name;
				std::ostringstream le;
				le << "INSERT OR IGNORE INTO __orch__.lineage_edges "
				   << "(src_dataset, dst_dataset, via_task, source) VALUES ("
				   << SqlEscape(in_full) << ", " << SqlEscape(out_full)
				   << ", " << SqlEscape(task.name) << ", 'sql_parser');";
				con.Query(le.str());
			}
		}
		// Project newly-inserted lineage_edges into asset_edges (idempotent).
		con.Query(
		    "INSERT OR IGNORE INTO __orch__.asset_edges "
		    "(upstream_asset, downstream_asset, via_task, edge_type) "
		    "SELECT le.src_dataset, le.dst_dataset, le.via_task, "
		    "       COALESCE(NULLIF(le.transform_type, ''), 'direct') "
		    "FROM __orch__.lineage_edges le "
		    "WHERE EXISTS (SELECT 1 FROM __orch__.assets a WHERE a.name = le.src_dataset) "
		    "  AND EXISTS (SELECT 1 FROM __orch__.assets a WHERE a.name = le.dst_dataset);");

		// Phase column-lineage: extract column-level dependencies from the task SQL
		// (uses DuckDB's catalog DESCRIBE for SELECT * resolution).
		string cl_json;
		try {
			cl_json = RecordColumnLineage(con, sql_to_run, task.name, task_inputs);
		} catch (...) {
			// best-effort; never let lineage extraction fail the task
		}
		// Emit COMPLETE with optional columnLineage facet attached to the first output.
		string complete_event = OlEventJson("COMPLETE", finished, run_uuid, pipeline_run_id,
		                                     g_orch_namespace, task.name, task_inputs,
		                                     task_outputs, "");
		if (!cl_json.empty() && !task_outputs.empty()) {
			string facet = BuildColumnLineageFacet(cl_json, task_inputs);
			if (!facet.empty()) {
				// Patch the first output to include the columnLineage facet.
				// OL output JSON shape: {"namespace":...,"name":...} — we add ",facets":{"columnLineage":<facet>}
				// We do textual splice: replace the closing `}` of the first output dataset.
				string needle = "{\"namespace\":" + JsonEscape(task_outputs[0].ns) + ",\"name\":" +
				                 JsonEscape(task_outputs[0].name) + "}";
				size_t pos = complete_event.find(needle);
				if (pos != string::npos) {
					string replacement = "{\"namespace\":" + JsonEscape(task_outputs[0].ns) +
					                      ",\"name\":" + JsonEscape(task_outputs[0].name) +
					                      ",\"facets\":{\"columnLineage\":" + facet + "}}";
					complete_event.replace(pos, needle.length(), replacement);
				}
			}
		}
		EmitOlEvent(complete_event);
	} else {
		std::ostringstream ins;
		ins << "INSERT INTO __orch__.runs (run_id, pipeline_run_id, task_name, started_at, "
		    << "finished_at, status, error_message, retry_count) VALUES ("
		    << SqlEscape(run_uuid) << ", " << SqlEscape(pipeline_run_id) << ", "
		    << SqlEscape(task.name) << ", '" << started << "', '" << finished << "', 'failed', "
		    << SqlEscape(error_msg) << ", " << retry_count << ");";
		con.Query(ins.str());

		// Phase 13: record a 'failed' materialization row for each declared
		// Asset so failures show up in `asset materializations` history.
		// Phase 14: scoped to the partition that just failed.
		{
			std::ostringstream mat;
			mat << "INSERT OR IGNORE INTO __orch__.asset_materializations "
			    << "(asset_name, partition_key, materialized_at, run_id, rows, bytes, status) "
			    << "SELECT name, " << SqlEscape(partition_key)
			    << ", TIMESTAMP '" << finished << "', "
			    << "CAST(" << SqlEscape(run_uuid) << " AS UUID), NULL, NULL, 'failed' "
			    << "FROM __orch__.assets WHERE defined_by_task = "
			    << SqlEscape(task.name) << ";";
			con.Query(mat.str());
		}

		EmitOlEvent(OlEventJson("FAIL", finished, run_uuid, pipeline_run_id, g_orch_namespace,
		                         task.name, task_inputs, task_outputs, error_msg));
	}
	return success;
}

static void OrchRunPragma(ClientContext &context, const FunctionParameters &parameters) {
	Connection con(*context.db);
	EnsureOrchSchema(con);

	auto tasks_json = TasksToJson(con);
	bool ok = false;
	auto dag_json = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_build_dag(reinterpret_cast<const uint8_t *>(tasks_json.c_str()),
		                          tasks_json.size(), op, ol);
	        },
	    ok);
	if (!ok) {
		throw InvalidInputException("DAG build failed: " + dag_json);
	}

	// Build layers for parallel execution
	auto layers_json = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_topo_layers(reinterpret_cast<const uint8_t *>(tasks_json.c_str()),
		                             tasks_json.size(), op, ol);
	        },
	    ok);
	std::vector<std::vector<string>> layers;
	if (ok) {
		auto ld = yyjson_ns::yyjson_read(layers_json.c_str(), layers_json.size(), 0);
		auto lr = yyjson_ns::yyjson_doc_get_root(ld);
		if (lr && yyjson_ns::yyjson_is_arr(lr)) {
			size_t i, m;
			yyjson_ns::yyjson_val *layer;
			yyjson_arr_foreach(lr, i, m, layer) {
				std::vector<string> names;
				if (yyjson_ns::yyjson_is_arr(layer)) {
					size_t j, mm;
					yyjson_ns::yyjson_val *v;
					yyjson_arr_foreach(layer, j, mm, v) {
						const char *s = yyjson_ns::yyjson_get_str(v);
						if (s) names.emplace_back(s);
					}
				}
				layers.push_back(std::move(names));
			}
		}
		yyjson_ns::yyjson_doc_free(ld);
	}

	auto rows = LoadTaskRows(con);
	std::map<string, TaskRow> by_name;
	for (auto &r : rows) by_name[r.name] = r;

	auto uuid_result = con.Query("SELECT uuid()::VARCHAR");
	string pipeline_run_id = uuid_result->Collection().GetValue(0, 0).ToString();

	std::mutex sk_mu;
	std::set<string> failed_tasks;
	std::set<string> skipped_tasks;
	std::vector<std::pair<string, string>> statuses;

	int max_par = g_max_parallel.load();

	for (auto &layer : layers) {
		// Filter out skipped tasks in this layer
		std::vector<string> to_run;
		std::vector<string> to_skip;
		for (auto &name : layer) {
			std::lock_guard<std::mutex> lk(sk_mu);
			if (skipped_tasks.count(name)) {
				to_skip.push_back(name);
			} else {
				to_run.push_back(name);
			}
		}

		// Mark skipped tasks
		for (auto &name : to_skip) {
			auto run_uuid = con.Query("SELECT uuid()::VARCHAR")->Collection().GetValue(0, 0).ToString();
			std::ostringstream ins;
			ins << "INSERT INTO __orch__.runs (run_id, pipeline_run_id, task_name, started_at, "
			    << "finished_at, status, rows_count, retry_count) VALUES ("
			    << SqlEscape(run_uuid) << ", " << SqlEscape(pipeline_run_id) << ", "
			    << SqlEscape(name) << ", '" << IsoNow() << "', '" << IsoNow()
			    << "', 'skipped', 0, 0);";
			con.Query(ins.str());
			statuses.push_back({name, "skipped"});
		}

		// Run layer: parallel if max_par > 1 and layer has > 1 task
		if (to_run.size() > 1 && max_par > 1) {
			std::vector<std::thread> threads;
			std::mutex stat_mu;
			size_t batch = (size_t)max_par;
			for (size_t start = 0; start < to_run.size(); start += batch) {
				size_t end = std::min(start + batch, to_run.size());
				for (size_t i = start; i < end; i++) {
					string name = to_run[i];
					threads.emplace_back([&, name]() {
						try {
							Connection thread_con(*context.db);
							auto it = by_name.find(name);
							if (it == by_name.end()) return;
							bool s = RunSingleTask(thread_con, it->second, pipeline_run_id,
							                        tasks_json);
							{
								std::lock_guard<std::mutex> lk(stat_mu);
								statuses.push_back({name, s ? "success" : "failed"});
								if (!s) {
									std::lock_guard<std::mutex> lk2(sk_mu);
									failed_tasks.insert(name);
								}
							}
						} catch (...) {
							std::lock_guard<std::mutex> lk(sk_mu);
							failed_tasks.insert(name);
						}
					});
				}
				for (auto &t : threads) {
					if (t.joinable()) t.join();
				}
				threads.clear();
			}
		} else {
			for (auto &name : to_run) {
				auto it = by_name.find(name);
				if (it == by_name.end()) continue;
				bool s = RunSingleTask(con, it->second, pipeline_run_id, tasks_json);
				statuses.push_back({name, s ? "success" : "failed"});
				if (!s) {
					std::lock_guard<std::mutex> lk(sk_mu);
					failed_tasks.insert(name);
				}
			}
		}

		// Compute downstream skips for any failed tasks
		std::set<string> failed_now;
		{
			std::lock_guard<std::mutex> lk(sk_mu);
			failed_now = failed_tasks;
		}
		for (auto &name : failed_now) {
			bool ok2 = false;
			auto down_json = CallRustString(
			    [&](uint8_t **op, size_t *ol) {
				    return orch_downstream_of(
				        reinterpret_cast<const uint8_t *>(tasks_json.c_str()), tasks_json.size(),
				        reinterpret_cast<const uint8_t *>(name.c_str()), name.size(), op, ol);
			        },
			    ok2);
			if (ok2) {
				auto d = yyjson_ns::yyjson_read(down_json.c_str(), down_json.size(), 0);
				auto dr = yyjson_ns::yyjson_doc_get_root(d);
				if (dr && yyjson_ns::yyjson_is_arr(dr)) {
					size_t idx, m;
					yyjson_ns::yyjson_val *v;
					std::lock_guard<std::mutex> lk(sk_mu);
					yyjson_arr_foreach(dr, idx, m, v) {
						const char *s = yyjson_ns::yyjson_get_str(v);
						if (s) skipped_tasks.insert(s);
					}
				}
				yyjson_ns::yyjson_doc_free(d);
			}
		}
	}


	// Update lineage_edges
	auto doc2 = yyjson_ns::yyjson_read(dag_json.c_str(), dag_json.size(), 0);
	auto root2 = yyjson_ns::yyjson_doc_get_root(doc2);
	auto le = yyjson_ns::yyjson_obj_get(root2, "lineage_edges");
	if (le && yyjson_ns::yyjson_is_arr(le)) {
		size_t idx, max;
		yyjson_ns::yyjson_val *e;
		yyjson_arr_foreach(le, idx, max, e) {
			auto src_v = yyjson_ns::yyjson_obj_get(e, "src_dataset");
			auto dst_v = yyjson_ns::yyjson_obj_get(e, "dst_dataset");
			auto via_v = yyjson_ns::yyjson_obj_get(e, "via_task");
			if (!src_v || !dst_v || !via_v) continue;
			std::ostringstream upd;
			upd << "INSERT OR IGNORE INTO __orch__.lineage_edges "
			    << "(src_dataset, dst_dataset, via_task, source) VALUES ("
			    << SqlEscape(yyjson_ns::yyjson_get_str(src_v)) << ", "
			    << SqlEscape(yyjson_ns::yyjson_get_str(dst_v)) << ", "
			    << SqlEscape(yyjson_ns::yyjson_get_str(via_v)) << ", 'sql_parser');";
			con.Query(upd.str());
		}
	}
	auto te = yyjson_ns::yyjson_obj_get(root2, "task_edges");
	if (te && yyjson_ns::yyjson_is_arr(te)) {
		size_t idx, max;
		yyjson_ns::yyjson_val *e;
		yyjson_arr_foreach(te, idx, max, e) {
			auto from_v = yyjson_ns::yyjson_obj_get(e, "from");
			auto to_v = yyjson_ns::yyjson_obj_get(e, "to");
			if (!from_v || !to_v) continue;
			std::ostringstream upd;
			upd << "INSERT OR IGNORE INTO __orch__.task_edges (upstream, downstream) VALUES ("
			    << SqlEscape(yyjson_ns::yyjson_get_str(from_v)) << ", "
			    << SqlEscape(yyjson_ns::yyjson_get_str(to_v)) << ");";
			con.Query(upd.str());
		}
	}
	yyjson_ns::yyjson_doc_free(doc2);

	// Phase 13 m2: project __orch__.lineage_edges into __orch__.asset_edges.
	// Both ends must be registered Assets (auto-derived from @outputs or
	// explicitly via @asset) to count as a real Asset edge — anonymous
	// upstreams (e.g. raw source files not declared as Assets) get dropped
	// here. Idempotent: INSERT OR IGNORE keys on
	// (upstream_asset, downstream_asset, via_task).
	{
		const char *kProject =
		    "INSERT OR IGNORE INTO __orch__.asset_edges "
		    "(upstream_asset, downstream_asset, via_task, edge_type) "
		    "SELECT le.src_dataset, le.dst_dataset, le.via_task, "
		    "       COALESCE(NULLIF(le.transform_type, ''), 'direct') AS edge_type "
		    "FROM __orch__.lineage_edges le "
		    "WHERE EXISTS (SELECT 1 FROM __orch__.assets a WHERE a.name = le.src_dataset) "
		    "  AND EXISTS (SELECT 1 FROM __orch__.assets a WHERE a.name = le.dst_dataset);";
		con.Query(kProject);
	}
}

// ========================================================================
// PRAGMA: orch_test — run @test assertions
// ========================================================================

static bool EvalAssertion(Connection &con, const string &query, const string &assertion,
                          string &error_out) {
	auto r = con.Query(query);
	if (r->HasError()) {
		error_out = "test query error: " + r->GetError();
		return false;
	}
	// Parse assertion: "expect 0", "expect_gt 5", "expect_empty", "expect_non_empty"
	std::istringstream as(assertion);
	string verb;
	as >> verb;

	if (verb == "expect_empty") {
		if (r->RowCount() == 0) return true;
		error_out = "expected empty, got " + std::to_string(r->RowCount()) + " rows";
		return false;
	}
	if (verb == "expect_non_empty") {
		if (r->RowCount() > 0) return true;
		error_out = "expected non-empty";
		return false;
	}
	int64_t bound = 0;
	as >> bound;
	if (r->RowCount() == 0) {
		error_out = "expected single value, got 0 rows";
		return false;
	}
	auto v = r->Collection().GetValue(0, 0);
	int64_t actual = v.IsNull() ? 0 : v.GetValue<int64_t>();
	if (verb == "expect") {
		if (actual == bound) return true;
		error_out = "expected " + std::to_string(bound) + ", got " + std::to_string(actual);
		return false;
	}
	if (verb == "expect_gt") {
		if (actual > bound) return true;
		error_out = "expected > " + std::to_string(bound) + ", got " + std::to_string(actual);
		return false;
	}
	if (verb == "expect_lt") {
		if (actual < bound) return true;
		error_out = "expected < " + std::to_string(bound) + ", got " + std::to_string(actual);
		return false;
	}
	error_out = "unknown assertion: " + assertion;
	return false;
}

static void OrchTestPragma(ClientContext &context, const FunctionParameters &parameters) {
	Connection con(*context.db);
	EnsureOrchSchema(con);
	auto tests = con.Query(
	    "SELECT task_name, test_idx, query, assertion FROM __orch__.tests "
	    "ORDER BY task_name, test_idx");
	if (tests->HasError()) return;
	int passed = 0, failed = 0;
	for (idx_t i = 0; i < tests->RowCount(); i++) {
		string task = tests->Collection().GetValue(0, i).ToString();
		string q = tests->Collection().GetValue(2, i).ToString();
		string a = tests->Collection().GetValue(3, i).ToString();
		string err;
		bool ok = EvalAssertion(con, q, a, err);
		if (ok) {
			passed++;
		} else {
			failed++;
			Printer::Print("FAIL " + task + ": " + a + " — " + err);
		}
	}
	Printer::Print("Tests: " + std::to_string(passed) + " passed, " +
	               std::to_string(failed) + " failed");
}

// ========================================================================
// PRAGMA: orch_visualize — return Mermaid diagram via PRINT statement
// ========================================================================
//
// Pragma functions can't directly print, but they can return a SELECT statement.
// We return: SELECT '<mermaid>' AS mermaid;

static string OrchVisualizePragma(ClientContext &context, const FunctionParameters &parameters) {
	Connection con(*context.db);
	EnsureOrchSchema(con);
	auto tasks_json = TasksToJson(con);

	bool ok = false;
	auto dag_json = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_build_dag(reinterpret_cast<const uint8_t *>(tasks_json.c_str()),
		                          tasks_json.size(), op, ol);
	        },
	    ok);
	if (!ok) {
		throw InvalidInputException("DAG build failed: " + dag_json);
	}

	int32_t mode = 0; // default lineage
	if (!parameters.values.empty()) {
		string mode_str = parameters.values[0].GetValue<string>();
		if (mode_str == "dag") mode = 1;
		else if (mode_str == "combined") mode = 2;
	}

	// Build statuses array from latest run
	std::ostringstream stats_sql;
	stats_sql << "SELECT to_json(list({task_name, status})) FROM ("
	          << "SELECT task_name, status FROM __orch__.runs "
	          << "QUALIFY row_number() OVER (PARTITION BY task_name ORDER BY started_at DESC) = 1)";
	string statuses_json = "[]";
	auto stat_result = con.Query(stats_sql.str());
	if (!stat_result->HasError() && stat_result->RowCount() > 0) {
		auto v = stat_result->Collection().GetValue(0, 0).ToString();
		if (!v.empty() && v != "NULL") {
			// Convert from {task_name: x, status: y} to [x, y]
			auto d = yyjson_ns::yyjson_read(v.c_str(), v.size(), 0);
			if (d) {
				auto r = yyjson_ns::yyjson_doc_get_root(d);
				std::ostringstream out;
				out << "[";
				size_t idx, max;
				yyjson_ns::yyjson_val *e;
				bool first = true;
				yyjson_arr_foreach(r, idx, max, e) {
					if (!first) out << ",";
					first = false;
					auto n = yyjson_ns::yyjson_obj_get(e, "task_name");
					auto s = yyjson_ns::yyjson_obj_get(e, "status");
					out << "[" << "\"" << (n ? yyjson_ns::yyjson_get_str(n) : "")
					    << "\",\"" << (s ? yyjson_ns::yyjson_get_str(s) : "") << "\"]";
				}
				out << "]";
				statuses_json = out.str();
				yyjson_ns::yyjson_doc_free(d);
			}
		}
	}

	auto mermaid = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_render_mermaid(
		        reinterpret_cast<const uint8_t *>(dag_json.c_str()), dag_json.size(), mode,
		        reinterpret_cast<const uint8_t *>(statuses_json.c_str()), statuses_json.size(),
		        op, ol);
	        },
	    ok);
	if (!ok) {
		return "SELECT 'mermaid render failed' AS mermaid;";
	}

	std::ostringstream sql;
	sql << "SELECT " << SqlEscape(mermaid) << " AS mermaid;";
	return sql.str();
}

// ========================================================================
// Phase 13 m2: Asset read-side pragmas (`pragma_query_t`).
//
// All return a SELECT statement so duckdb prints rows like any other query
// and the Rust CLI can pipe through `.mode json`. Match the existing
// `orch_visualize` pattern — no new TableFunction infrastructure needed.
// ========================================================================

// Make sure the Asset schema exists before each query. Cheap (CREATE IF NOT
// EXISTS only) and protects against callers who hit asset pragmas before
// `orch_init` / `orch_register` have run.
static void EnsureAssetSchemaCheap(ClientContext &context) {
	Connection con(*context.db);
	EnsureOrchSchema(con);
}

// PRAGMA orch_asset_list()                — all assets.
// PRAGMA orch_asset_list_group(group_name) — filter by group_name (empty
//                                            string = all). Two-pragma split
//                                            sidesteps DuckDB pragma optional
//                                            positional-arg quirks.
static string OrchAssetListPragma(ClientContext &context, const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	(void)parameters;
	return "SELECT name, kind, group_name, owner, description, "
	       "code_version, defined_by_task, tags, created_at "
	       "FROM __orch__.assets ORDER BY name;";
}

static string OrchAssetListGroupPragma(ClientContext &context,
                                        const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	string group_filter;
	if (!parameters.values.empty() && !parameters.values[0].IsNull()) {
		group_filter = parameters.values[0].GetValue<string>();
	}
	std::ostringstream sql;
	sql << "SELECT name, kind, group_name, owner, description, "
	    << "code_version, defined_by_task, tags, created_at "
	    << "FROM __orch__.assets";
	if (!group_filter.empty()) {
		sql << " WHERE group_name = " << SqlEscape(group_filter);
	}
	sql << " ORDER BY name;";
	return sql.str();
}

static string OrchAssetShowPragma(ClientContext &context, const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException("orch_asset_show requires an asset name");
	}
	string name = parameters.values[0].GetValue<string>();
	std::ostringstream sql;
	sql << "SELECT name, kind, location, group_name, owner, description, "
	    << "code_version, defined_by_task, tags, created_at "
	    << "FROM __orch__.assets WHERE name = " << SqlEscape(name) << ";";
	return sql.str();
}

static string OrchAssetMaterializationsPragma(ClientContext &context,
                                                const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException(
		    "orch_asset_materializations requires an asset name");
	}
	string name = parameters.values[0].GetValue<string>();
	int64_t limit = 50;
	if (parameters.values.size() > 1 && !parameters.values[1].IsNull()) {
		limit = parameters.values[1].GetValue<int64_t>();
		if (limit <= 0) limit = 50;
	}
	std::ostringstream sql;
	sql << "SELECT asset_name, partition_key, materialized_at, run_id, "
	    << "rows, bytes, status FROM __orch__.asset_materializations "
	    << "WHERE asset_name = " << SqlEscape(name)
	    << " ORDER BY materialized_at DESC LIMIT " << limit << ";";
	return sql.str();
}

// Render Mermaid centered on `focal`. Pulls upstream + downstream edges
// (one hop each direction) from `__orch__.asset_edges` and hands off to the
// Rust Mermaid renderer via FFI. Returns a single-row SELECT '...' AS mermaid.
static string OrchAssetLineagePragma(ClientContext &context,
                                      const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException("orch_asset_lineage requires an asset name");
	}
	string focal = parameters.values[0].GetValue<string>();
	Connection con(*context.db);

	std::ostringstream eq;
	eq << "SELECT to_json(list({"
	   << "upstream_asset: upstream_asset, "
	   << "downstream_asset: downstream_asset, "
	   << "via_task: via_task, "
	   << "edge_type: edge_type})) "
	   << "FROM __orch__.asset_edges "
	   << "WHERE upstream_asset = " << SqlEscape(focal)
	   << " OR downstream_asset = " << SqlEscape(focal) << ";";
	string edges_json = "[]";
	auto er = con.Query(eq.str());
	if (!er->HasError() && er->RowCount() > 0 && !er->Collection().GetValue(0, 0).IsNull()) {
		auto v = er->Collection().GetValue(0, 0).ToString();
		if (!v.empty() && v != "NULL") {
			edges_json = v;
		}
	}

	bool ok = false;
	auto mermaid = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_render_asset_lineage(
		        reinterpret_cast<const uint8_t *>(focal.c_str()), focal.size(),
		        reinterpret_cast<const uint8_t *>(edges_json.c_str()),
		        edges_json.size(), op, ol);
	        },
	    ok);
	if (!ok) {
		return "SELECT 'asset lineage render failed' AS mermaid;";
	}
	std::ostringstream sql;
	sql << "SELECT " << SqlEscape(mermaid) << " AS mermaid;";
	return sql.str();
}

// Best-effort per-Asset health: last materialization status + age (seconds),
// total/successful/failed runs in the last 24h. NULL columns for Assets that
// have never materialized.
//
// Phase 16: also surfaces
//   * `freshness_lag_seconds`  — raw value from `@freshness max_lag=...`
//   * `freshness_status`       — 'ok' | 'violated' | 'none'
//                                (computed from age_seconds vs the policy)
static string OrchAssetHealthPragma(ClientContext &context,
                                     const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	(void)parameters;
	std::ostringstream sql;
	sql << "WITH latest AS ("
	    << "  SELECT asset_name, status AS last_status, materialized_at AS last_at "
	    << "  FROM __orch__.asset_materializations "
	    << "  QUALIFY row_number() OVER (PARTITION BY asset_name ORDER BY materialized_at DESC) = 1"
	    << "), recent AS ("
	    << "  SELECT asset_name, "
	    << "         count(*) AS runs_24h, "
	    << "         count(*) FILTER (WHERE status = 'failed') AS failed_24h, "
	    << "         count(*) FILTER (WHERE status = 'success') AS success_24h "
	    << "  FROM __orch__.asset_materializations "
	    << "  WHERE materialized_at >= current_timestamp::TIMESTAMP - INTERVAL 24 HOUR "
	    << "  GROUP BY asset_name"
	    << ") "
	    << "SELECT a.name AS asset_name, a.kind, a.group_name, "
	    << "       l.last_status, l.last_at, "
	    << "       CASE WHEN l.last_at IS NULL THEN NULL "
	    << "            ELSE epoch(current_timestamp::TIMESTAMP - l.last_at) END AS age_seconds, "
	    << "       COALESCE(r.runs_24h, 0)    AS runs_24h, "
	    << "       COALESCE(r.success_24h, 0) AS success_24h, "
	    << "       COALESCE(r.failed_24h, 0)  AS failed_24h, "
	    << "       a.freshness_lag_seconds   AS freshness_lag_seconds, "
	    // Phase 16: 'none' when no policy; otherwise compare current age
	    // (computed inline because the SELECT alias isn't visible in CASE).
	    // 'violated' when never materialized AND a policy is set, or when
	    // age_seconds > freshness_lag_seconds; else 'ok'.
	    << "       CASE "
	    << "         WHEN a.freshness_lag_seconds IS NULL THEN 'none' "
	    << "         WHEN l.last_at IS NULL THEN 'violated' "
	    << "         WHEN epoch(current_timestamp::TIMESTAMP - l.last_at) "
	    << "              > a.freshness_lag_seconds THEN 'violated' "
	    << "         ELSE 'ok' "
	    << "       END AS freshness_status "
	    << "FROM __orch__.assets a "
	    << "LEFT JOIN latest l ON l.asset_name = a.name "
	    << "LEFT JOIN recent r ON r.asset_name = a.name "
	    << "ORDER BY a.name;";
	return sql.str();
}

// ========================================================================
// Phase 16: Asset Check execution.
//
// Surfaces:
//   * PRAGMA orch_check_run('asset.name')   — execute all declared checks
//                                              and return one row per check
//   * PRAGMA orch_check_history('asset.name', limit) — recent results
//
// Also exposed as a helper (`RunChecksForAsset`) so successful task runs
// can auto-execute every check on each output asset.
// ========================================================================

struct CheckRow {
	string check_name;
	string sql;
	string expect_type;   // 'eq' | 'gt' | 'lt' | 'between' | 'not_null'
	string expect_value;  // raw text; parsed at compare time
	string severity;      // 'error' | 'warn'
};

static std::vector<CheckRow> LoadChecksForAsset(Connection &con, const string &asset_name) {
	std::vector<CheckRow> out;
	std::ostringstream q;
	q << "SELECT check_name, sql, expect_type, expect_value, severity "
	  << "FROM __orch__.asset_checks WHERE asset_name = " << SqlEscape(asset_name)
	  << " ORDER BY check_name;";
	auto r = con.Query(q.str());
	if (r->HasError()) return out;
	for (idx_t i = 0; i < r->RowCount(); i++) {
		CheckRow cr;
		cr.check_name = r->Collection().GetValue(0, i).ToString();
		cr.sql = r->Collection().GetValue(1, i).ToString();
		cr.expect_type = r->Collection().GetValue(2, i).ToString();
		auto ev = r->Collection().GetValue(3, i);
		cr.expect_value = ev.IsNull() ? string() : ev.ToString();
		auto sv = r->Collection().GetValue(4, i);
		cr.severity = sv.IsNull() ? string("error") : sv.ToString();
		out.push_back(std::move(cr));
	}
	return out;
}

// Substitute `${asset}` (identifier interpolation) in a check SQL with the
// owning Asset's name. Plain string replace — matches the ROADMAP example
// and the existing no-Jinja policy for non-typed substitutions. The asset
// name is the only piece that varies per execution; the check SQL itself
// is user-authored and trusted.
static string SubstituteAssetVar(const string &sql, const string &asset_name) {
	const string needle = "${asset}";
	if (sql.find(needle) == string::npos) return sql;
	string out;
	out.reserve(sql.size() + asset_name.size());
	size_t i = 0;
	while (i < sql.size()) {
		size_t pos = sql.find(needle, i);
		if (pos == string::npos) {
			out.append(sql, i, string::npos);
			break;
		}
		out.append(sql, i, pos - i);
		out.append(asset_name);
		i = pos + needle.size();
	}
	return out;
}

// Compare a scalar Value (returned by the check SQL) against the declared
// expectation. Returns true on pass. `actual_out` is the rendered scalar
// for logging into asset_check_results.actual_value.
static bool EvalCheckScalar(const Value &actual_v, const string &expect_type,
                             const string &expect_value, string &actual_out,
                             string &reason_out) {
	if (expect_type == "not_null") {
		actual_out = actual_v.IsNull() ? string("NULL") : actual_v.ToString();
		bool pass = !actual_v.IsNull();
		if (!pass) reason_out = "actual is NULL";
		return pass;
	}
	if (actual_v.IsNull()) {
		actual_out = "NULL";
		reason_out = "actual is NULL";
		return false;
	}
	actual_out = actual_v.ToString();
	// Numeric comparison covers BIGINT/INTEGER/DOUBLE/etc. via DOUBLE cast;
	// string fallback for non-numeric scalars.
	auto try_double = [](const string &s, double &out) -> bool {
		if (s.empty()) return false;
		try {
			size_t end = 0;
			out = std::stod(s, &end);
			while (end < s.size() && (s[end] == ' ' || s[end] == '\t')) end++;
			return end == s.size();
		} catch (...) {
			return false;
		}
	};
	double a_d = 0, b_d = 0;
	bool a_num = try_double(actual_out, a_d);
	if (expect_type == "between") {
		// expect_value = "lo,hi"
		auto comma = expect_value.find(',');
		if (comma == string::npos) {
			reason_out = "between: bad expect_value `" + expect_value + "`";
			return false;
		}
		string lo = expect_value.substr(0, comma);
		string hi = expect_value.substr(comma + 1);
		double lo_d = 0, hi_d = 0;
		bool num_ok = a_num && try_double(lo, lo_d) && try_double(hi, hi_d);
		if (!num_ok) {
			reason_out = "between: non-numeric comparison";
			return false;
		}
		bool pass = a_d >= lo_d && a_d <= hi_d;
		if (!pass) {
			reason_out = "expected between " + lo + " and " + hi + ", got " + actual_out;
		}
		return pass;
	}
	bool b_num = try_double(expect_value, b_d);
	if (expect_type == "eq") {
		bool pass = (a_num && b_num) ? (a_d == b_d) : (actual_out == expect_value);
		if (!pass) reason_out = "expected " + expect_value + ", got " + actual_out;
		return pass;
	}
	if (expect_type == "gt") {
		bool pass = a_num && b_num && a_d > b_d;
		if (!pass) reason_out = "expected > " + expect_value + ", got " + actual_out;
		return pass;
	}
	if (expect_type == "lt") {
		bool pass = a_num && b_num && a_d < b_d;
		if (!pass) reason_out = "expected < " + expect_value + ", got " + actual_out;
		return pass;
	}
	reason_out = "unknown expect_type `" + expect_type + "`";
	return false;
}

// Execute every declared check for `asset_name`. Inserts one row per check
// into __orch__.asset_check_results tagged with `run_id` (a UUID string).
// Returns the per-check outcomes for in-process consumers.
static std::vector<CheckResult>
RunChecksForAsset(Connection &con, const string &asset_name, const string &run_id) {
	std::vector<CheckResult> out;
	auto checks = LoadChecksForAsset(con, asset_name);
	if (checks.empty()) return out;
	for (auto &c : checks) {
		CheckResult cr;
		cr.check_name = c.check_name;
		cr.severity = c.severity.empty() ? string("error") : c.severity;
		// Human-readable expected string for the pragma return + logging.
		if (c.expect_type == "not_null") {
			cr.expected = "NOT NULL";
		} else if (c.expect_type == "between") {
			cr.expected = "between " + c.expect_value;
		} else {
			cr.expected = c.expect_type + " " + c.expect_value;
		}
		string substituted = SubstituteAssetVar(c.sql, asset_name);
		auto qres = con.Query(substituted);
		if (qres->HasError() || qres->RowCount() == 0 ||
		    qres->ColumnCount() == 0) {
			cr.status = "fail";
			cr.actual_value = "ERROR";
			cr.reason = qres->HasError() ? qres->GetError() : "check SQL returned no rows";
		} else {
			Value v = qres->Collection().GetValue(0, 0);
			string actual_str, reason;
			bool pass = EvalCheckScalar(v, c.expect_type, c.expect_value, actual_str, reason);
			cr.status = pass ? "pass" : "fail";
			cr.actual_value = actual_str;
			cr.reason = reason;
		}
		// Log the execution. PK is (asset, check, executed_at) — sleeping
		// briefly is unnecessary because we're already inside one logical
		// run and DuckDB's TIMESTAMP has microsecond resolution.
		std::ostringstream ins;
		ins << "INSERT OR REPLACE INTO __orch__.asset_check_results "
		    << "(asset_name, check_name, run_id, executed_at, status, actual_value) "
		    << "VALUES ("
		    << SqlEscape(asset_name) << ", "
		    << SqlEscape(c.check_name) << ", "
		    << (run_id.empty() ? string("NULL") : ("CAST(" + SqlEscape(run_id) + " AS UUID)"))
		    << ", current_timestamp, "
		    << SqlEscape(cr.status) << ", "
		    << SqlEscape(cr.actual_value)
		    << ");";
		con.Query(ins.str());
		out.push_back(std::move(cr));
	}
	return out;
}

// PRAGMA orch_check_run('asset.name')
// Side effect: insert one row per declared check into asset_check_results.
// Returns: one row per check (check_name, status, actual_value, expected,
//          severity, reason).
static string OrchCheckRunPragma(ClientContext &context,
                                   const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException("orch_check_run requires an asset name");
	}
	string asset_name = parameters.values[0].GetValue<string>();
	Connection con(*context.db);
	auto run_id = con.Query("SELECT uuid()::VARCHAR")->Collection().GetValue(0, 0).ToString();
	auto results = RunChecksForAsset(con, asset_name, run_id);
	if (results.empty()) {
		// No checks registered — return an empty result set with the
		// expected column shape so JSON consumers still get a stable schema.
		std::ostringstream o;
		o << "SELECT NULL::VARCHAR AS check_name, NULL::VARCHAR AS status, "
		  << "NULL::VARCHAR AS actual_value, NULL::VARCHAR AS expected, "
		  << "NULL::VARCHAR AS severity, NULL::VARCHAR AS reason "
		  << "WHERE FALSE;";
		return o.str();
	}
	// Build an inline VALUES list so the pragma returns rich per-check rows
	// without a second round-trip to the just-inserted result table (which
	// would risk picking up unrelated historical rows on collisions).
	std::ostringstream o;
	o << "SELECT * FROM (VALUES ";
	for (size_t i = 0; i < results.size(); i++) {
		if (i > 0) o << ", ";
		o << "("
		  << SqlEscape(results[i].check_name) << ", "
		  << SqlEscape(results[i].status) << ", "
		  << SqlEscape(results[i].actual_value) << ", "
		  << SqlEscape(results[i].expected) << ", "
		  << SqlEscape(results[i].severity) << ", "
		  << SqlEscape(results[i].reason)
		  << ")";
	}
	o << ") AS t(check_name, status, actual_value, expected, severity, reason);";
	return o.str();
}

// PRAGMA orch_check_history('asset.name', limit)
// Read-only: surface recent rows of __orch__.asset_check_results joined
// with __orch__.asset_checks for expect_type / expect_value context.
static string OrchCheckHistoryPragma(ClientContext &context,
                                       const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException("orch_check_history requires an asset name");
	}
	string asset_name = parameters.values[0].GetValue<string>();
	int64_t limit = 50;
	if (parameters.values.size() > 1 && !parameters.values[1].IsNull()) {
		limit = parameters.values[1].GetValue<int64_t>();
		if (limit <= 0) limit = 50;
	}
	std::ostringstream sql;
	sql << "SELECT r.asset_name, r.check_name, r.executed_at, r.status, "
	    << "       r.actual_value, c.expect_type, c.expect_value, c.severity "
	    << "FROM __orch__.asset_check_results r "
	    << "LEFT JOIN __orch__.asset_checks c "
	    << "  ON c.asset_name = r.asset_name AND c.check_name = r.check_name "
	    << "WHERE r.asset_name = " << SqlEscape(asset_name)
	    << " ORDER BY r.executed_at DESC LIMIT " << limit << ";";
	return sql.str();
}

// ========================================================================
// Phase 14: Partition read-side pragmas + backfill executor.
// ========================================================================

// `PRAGMA orch_asset_partitions('asset.name')` — list every registered
// partition for an Asset alongside its most-recent materialization status
// (NULL when never materialized).
static string OrchAssetPartitionsPragma(ClientContext &context,
                                          const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException("orch_asset_partitions requires an asset name");
	}
	string name = parameters.values[0].GetValue<string>();
	std::ostringstream sql;
	sql << "WITH latest AS ("
	    << "  SELECT asset_name, partition_key, status, materialized_at "
	    << "  FROM __orch__.asset_materializations "
	    << "  WHERE asset_name = " << SqlEscape(name)
	    << "  QUALIFY row_number() OVER (PARTITION BY asset_name, partition_key "
	    << "                              ORDER BY materialized_at DESC) = 1"
	    << ") "
	    << "SELECT p.asset_name, p.partition_key, p.dimension_values, "
	    << "       l.status AS last_status, l.materialized_at AS last_materialized_at "
	    << "FROM __orch__.asset_partitions p "
	    << "LEFT JOIN latest l "
	    << "  ON l.asset_name = p.asset_name AND l.partition_key = p.partition_key "
	    << "WHERE p.asset_name = " << SqlEscape(name)
	    << " ORDER BY p.partition_key;";
	return sql.str();
}

// `PRAGMA orch_asset_partitions_calendar('asset.name')` — render the
// calendar-style ASCII string as a single SELECT row. The CLI surfaces
// this via `duck-orch asset partitions`.
static string OrchAssetPartitionsCalendarPragma(ClientContext &context,
                                                  const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException(
		    "orch_asset_partitions_calendar requires an asset name");
	}
	string name = parameters.values[0].GetValue<string>();
	Connection con(*context.db);

	// Look up the partition definition stored on the task that defines
	// this Asset.
	string def_json;
	{
		std::ostringstream q;
		q << "SELECT t.partitions_json FROM __orch__.tasks t "
		  << "JOIN __orch__.assets a ON a.defined_by_task = t.name "
		  << "WHERE a.name = " << SqlEscape(name)
		  << " AND t.partitions_json IS NOT NULL LIMIT 1;";
		auto r = con.Query(q.str());
		if (!r->HasError() && r->RowCount() > 0 && !r->Collection().GetValue(0, 0).IsNull()) {
			def_json = r->Collection().GetValue(0, 0).ToString();
		}
	}
	if (def_json.empty()) {
		std::ostringstream s;
		s << "SELECT 'Asset " << name << " is not partitioned' AS calendar;";
		return s.str();
	}

	// Join partition registry with the last status per key.
	string rows_json = "[]";
	{
		std::ostringstream q;
		q << "WITH latest AS ("
		  << "  SELECT partition_key, status "
		  << "  FROM __orch__.asset_materializations "
		  << "  WHERE asset_name = " << SqlEscape(name)
		  << "  QUALIFY row_number() OVER (PARTITION BY partition_key "
		  << "                              ORDER BY materialized_at DESC) = 1"
		  << ") "
		  << "SELECT to_json(list({key: p.partition_key, status: l.status})) "
		  << "FROM __orch__.asset_partitions p "
		  << "LEFT JOIN latest l USING (partition_key) "
		  << "WHERE p.asset_name = " << SqlEscape(name) << ";";
		auto r = con.Query(q.str());
		if (!r->HasError() && r->RowCount() > 0 && !r->Collection().GetValue(0, 0).IsNull()) {
			rows_json = r->Collection().GetValue(0, 0).ToString();
		}
	}

	bool ok = false;
	auto cal = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_render_partition_calendar(
		        reinterpret_cast<const uint8_t *>(name.c_str()), name.size(),
		        reinterpret_cast<const uint8_t *>(def_json.c_str()), def_json.size(),
		        reinterpret_cast<const uint8_t *>(rows_json.c_str()), rows_json.size(),
		        op, ol);
	        },
	    ok);
	if (!ok) {
		return "SELECT 'calendar render failed' AS calendar;";
	}
	std::ostringstream sql;
	sql << "SELECT " << SqlEscape(cal) << " AS calendar;";
	return sql.str();
}

// Look up the task name that defines `asset_name` (via __orch__.assets
// defined_by_task). Returns empty string if not found.
static string LookupDefiningTask(Connection &con, const string &asset_name) {
	std::ostringstream q;
	q << "SELECT defined_by_task FROM __orch__.assets WHERE name = "
	  << SqlEscape(asset_name) << " LIMIT 1;";
	auto r = con.Query(q.str());
	if (r->HasError() || r->RowCount() == 0 || r->Collection().GetValue(0, 0).IsNull()) {
		return string();
	}
	return r->Collection().GetValue(0, 0).ToString();
}

// Shared backfill driver: re-run `task` for every partition in `keys`.
// Sequential; failures are recorded but do not stop iteration so the rest
// of the backfill completes (CLI surfaces the per-partition status).
static void RunBackfillKeys(Connection &con, const TaskRow &task,
                             const std::vector<string> &keys) {
	auto pipeline_uuid = con.Query("SELECT uuid()::VARCHAR")->Collection().GetValue(0, 0).ToString();
	for (auto &k : keys) {
		RunSingleTask(con, task, pipeline_uuid, string(), k);
	}
}

// Load partitions for an asset filtered by an optional [from, to] range.
// For Daily partitions the bounds are inclusive `YYYY-MM-DD`. For Static /
// Multi the filter is ignored (the full registered set is returned).
static std::vector<string> KeysFromRegistry(Connection &con, const string &asset_name,
                                              const string &from, const string &to) {
	std::vector<string> out;
	std::ostringstream q;
	q << "SELECT partition_key FROM __orch__.asset_partitions WHERE asset_name = "
	  << SqlEscape(asset_name);
	if (!from.empty()) {
		q << " AND partition_key >= " << SqlEscape(from);
	}
	if (!to.empty()) {
		q << " AND partition_key <= " << SqlEscape(to);
	}
	q << " ORDER BY partition_key;";
	auto r = con.Query(q.str());
	if (r->HasError()) return out;
	for (idx_t i = 0; i < r->RowCount(); i++) {
		out.push_back(r->Collection().GetValue(0, i).ToString());
	}
	return out;
}

// Filter `keys` to only those not yet successfully materialized.
static std::vector<string> FilterMissing(Connection &con, const string &asset_name,
                                           const std::vector<string> &keys) {
	if (keys.empty()) return keys;
	std::ostringstream q;
	q << "SELECT partition_key FROM __orch__.asset_materializations "
	  << "WHERE asset_name = " << SqlEscape(asset_name)
	  << " AND status = 'success';";
	std::set<string> done;
	auto r = con.Query(q.str());
	if (!r->HasError()) {
		for (idx_t i = 0; i < r->RowCount(); i++) {
			done.insert(r->Collection().GetValue(0, i).ToString());
		}
	}
	std::vector<string> out;
	for (auto &k : keys) {
		if (!done.count(k)) out.push_back(k);
	}
	return out;
}

// Look up a TaskRow by name. Throws on missing.
static TaskRow LoadTaskRowByName(Connection &con, const string &task_name) {
	auto rows = LoadTaskRows(con);
	for (auto &r : rows) {
		if (r.name == task_name) return r;
	}
	throw InvalidInputException("orch_backfill: task `" + task_name + "` not found");
}

// `PRAGMA orch_backfill('asset.name', 'YYYY-MM-DD', 'YYYY-MM-DD')`
//   Run every partition in [from, to]. Both bounds optional (NULL = open).
static void OrchBackfillPragma(ClientContext &context,
                                 const FunctionParameters &parameters) {
	Connection con(*context.db);
	EnsureOrchSchema(con);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException("orch_backfill requires an asset name");
	}
	string asset = parameters.values[0].GetValue<string>();
	string from = parameters.values.size() > 1 && !parameters.values[1].IsNull()
	                  ? parameters.values[1].GetValue<string>()
	                  : string();
	string to = parameters.values.size() > 2 && !parameters.values[2].IsNull()
	                ? parameters.values[2].GetValue<string>()
	                : string();
	string task_name = LookupDefiningTask(con, asset);
	if (task_name.empty()) {
		throw InvalidInputException("orch_backfill: no task defines asset `" + asset + "`");
	}
	auto task = LoadTaskRowByName(con, task_name);
	auto keys = KeysFromRegistry(con, asset, from, to);
	RunBackfillKeys(con, task, keys);
}

// `PRAGMA orch_backfill_missing('asset.name')` — same as orch_backfill
// but skips partitions whose latest status is already 'success'.
static void OrchBackfillMissingPragma(ClientContext &context,
                                        const FunctionParameters &parameters) {
	Connection con(*context.db);
	EnsureOrchSchema(con);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException("orch_backfill_missing requires an asset name");
	}
	string asset = parameters.values[0].GetValue<string>();
	string task_name = LookupDefiningTask(con, asset);
	if (task_name.empty()) {
		throw InvalidInputException(
		    "orch_backfill_missing: no task defines asset `" + asset + "`");
	}
	auto task = LoadTaskRowByName(con, task_name);
	auto keys = KeysFromRegistry(con, asset, "", "");
	keys = FilterMissing(con, asset, keys);
	RunBackfillKeys(con, task, keys);
}

// `PRAGMA orch_run_partition('asset.name', 'partition_key')` — run a
// single partition. Convenience for `duck-orch run <task> --partition K`.
static void OrchRunPartitionPragma(ClientContext &context,
                                     const FunctionParameters &parameters) {
	Connection con(*context.db);
	EnsureOrchSchema(con);
	if (parameters.values.size() < 2 || parameters.values[0].IsNull() ||
	    parameters.values[1].IsNull()) {
		throw InvalidInputException(
		    "orch_run_partition requires (asset_name, partition_key)");
	}
	string asset = parameters.values[0].GetValue<string>();
	string key = parameters.values[1].GetValue<string>();
	string task_name = LookupDefiningTask(con, asset);
	if (task_name.empty()) {
		throw InvalidInputException(
		    "orch_run_partition: no task defines asset `" + asset + "`");
	}
	auto task = LoadTaskRowByName(con, task_name);
	auto pipeline_uuid = con.Query("SELECT uuid()::VARCHAR")->Collection().GetValue(0, 0).ToString();
	RunSingleTask(con, task, pipeline_uuid, string(), key);
}

// ========================================================================
// Phase 15: AutomationCondition evaluator + sensor loop.
//
// Per-asset evaluation runs entirely in C++ — we query DB state to build
// an EvalContext snapshot, hand it to the Rust evaluator via FFI, then
// log the result to `__orch__.automation_evaluations`. When the condition
// is met (and the task is registered), the sensor runs the task directly
// via `RunSingleTask` (MVP — no separate run_queue table).
// ========================================================================

struct AutomationRow {
	string asset_name;
	string condition_dsl;
	int64_t target_lag_seconds = 0;
	bool target_lag_set = false;
	// Phase 16: freshness policy on this asset.
	int64_t freshness_lag_seconds = 0;
	bool freshness_lag_set = false;
	// Phase 18: interval tracking config.
	string interval_unit;           // e.g. "daily" — empty if not set
	int64_t interval_start_ts = 0;
	bool interval_start_set = false;
	int64_t lookback = 0;           // re-process trailing intervals near a gap
	bool allow_partials = false;    // include the in-progress interval
};

static std::vector<AutomationRow> LoadAutomationAssets(Connection &con) {
	std::vector<AutomationRow> out;
	auto r = con.Query(
	    "SELECT name, automation_condition, target_lag_seconds, freshness_lag_seconds, "
	    "       interval_unit, interval_start_ts, lookback, allow_partials "
	    "FROM __orch__.assets "
	    "WHERE automation_condition IS NOT NULL "
	    "ORDER BY name;");
	if (r->HasError()) return out;
	for (idx_t i = 0; i < r->RowCount(); i++) {
		AutomationRow row;
		row.asset_name = r->Collection().GetValue(0, i).ToString();
		row.condition_dsl = r->Collection().GetValue(1, i).ToString();
		auto tlv = r->Collection().GetValue(2, i);
		if (!tlv.IsNull()) {
			row.target_lag_seconds = tlv.GetValue<int64_t>();
			row.target_lag_set = true;
		}
		auto flv = r->Collection().GetValue(3, i);
		if (!flv.IsNull()) {
			row.freshness_lag_seconds = flv.GetValue<int64_t>();
			row.freshness_lag_set = true;
		}
		auto iuv = r->Collection().GetValue(4, i);
		if (!iuv.IsNull()) {
			row.interval_unit = iuv.ToString();
		}
		auto isv = r->Collection().GetValue(5, i);
		if (!isv.IsNull()) {
			row.interval_start_ts = isv.GetValue<int64_t>();
			row.interval_start_set = true;
		}
		auto lbv = r->Collection().GetValue(6, i);
		if (!lbv.IsNull()) {
			row.lookback = lbv.GetValue<int64_t>();
		}
		auto apv = r->Collection().GetValue(7, i);
		if (!apv.IsNull()) {
			row.allow_partials = apv.GetValue<bool>();
		}
		out.push_back(std::move(row));
	}
	return out;
}

// Build the EvalContext JSON the Rust FFI expects from current DB state.
// Pulls:
//   * upstream_max_materialized_at — max(materialized_at) across upstream
//     assets via __orch__.asset_edges
//   * own_last_materialized_at     — max(materialized_at) for this asset
//                                    where status='success'
//   * missing_partition_count      — partitions without any success row
//   * in_progress                  — any materialization with status='in_progress'
//   * freshness_lag_seconds        — Phase 16: passed straight through from
//                                    __orch__.assets.freshness_lag_seconds
//                                    (loaded into AutomationRow). NULL when
//                                    the asset has no `@freshness` policy.
static string BuildEvalContextJson(Connection &con, const AutomationRow &row,
                                    const string &now_iso) {
	auto val_or_null = [](DataChunk &) {}; // placeholder for clarity
	(void)val_or_null;

	auto query_string = [&](const string &q) -> string {
		auto r = con.Query(q);
		if (r->HasError() || r->RowCount() == 0 || r->Collection().GetValue(0, 0).IsNull()) {
			return string();
		}
		return r->Collection().GetValue(0, 0).ToString();
	};
	auto query_int = [&](const string &q) -> int64_t {
		auto r = con.Query(q);
		if (r->HasError() || r->RowCount() == 0 || r->Collection().GetValue(0, 0).IsNull()) {
			return 0;
		}
		return r->Collection().GetValue(0, 0).GetValue<int64_t>();
	};
	auto query_bool = [&](const string &q) -> bool {
		auto r = con.Query(q);
		if (r->HasError() || r->RowCount() == 0 || r->Collection().GetValue(0, 0).IsNull()) {
			return false;
		}
		return r->Collection().GetValue(0, 0).GetValue<bool>();
	};

	std::ostringstream q_up;
	q_up << "SELECT max(materialized_at)::VARCHAR FROM __orch__.asset_materializations "
	     << "WHERE asset_name IN (SELECT upstream_asset FROM __orch__.asset_edges "
	     << "WHERE downstream_asset = " << SqlEscape(row.asset_name) << ");";
	string upstream_max = query_string(q_up.str());

	std::ostringstream q_own;
	q_own << "SELECT max(materialized_at)::VARCHAR FROM __orch__.asset_materializations "
	      << "WHERE asset_name = " << SqlEscape(row.asset_name)
	      << " AND status = 'success';";
	string own_last = query_string(q_own.str());

	std::ostringstream q_miss;
	q_miss << "SELECT count(*) FROM __orch__.asset_partitions p "
	       << "WHERE p.asset_name = " << SqlEscape(row.asset_name)
	       << " AND NOT EXISTS (SELECT 1 FROM __orch__.asset_materializations m "
	       << "WHERE m.asset_name = p.asset_name AND m.partition_key = p.partition_key "
	       << "AND m.status = 'success');";
	int64_t missing = query_int(q_miss.str());

	std::ostringstream q_prog;
	q_prog << "SELECT EXISTS (SELECT 1 FROM __orch__.asset_materializations "
	       << "WHERE asset_name = " << SqlEscape(row.asset_name)
	       << " AND status = 'in_progress');";
	bool in_progress = query_bool(q_prog.str());

	auto json_or_null = [](const string &s) -> string {
		if (s.empty()) return "null";
		return JsonEscape(s);
	};

	// Phase 18: load stored intervals for on_interval() evaluation.
	// Returns a JSON array of [[start_ts, end_ts], ...] pairs.
	string stored_intervals_json = "[]";
	if (!row.interval_unit.empty()) {
		std::ostringstream q_iv;
		q_iv << "SELECT list([start_ts, end_ts] ORDER BY start_ts)::VARCHAR "
		     << "FROM __orch__.asset_intervals "
		     << "WHERE asset_name = " << SqlEscape(row.asset_name)
		     << "  AND status = 'success';";
		auto iv_r = con.Query(q_iv.str());
		if (!iv_r->HasError() && iv_r->RowCount() > 0 && !iv_r->Collection().GetValue(0, 0).IsNull()) {
			stored_intervals_json = iv_r->Collection().GetValue(0, 0).ToString();
		}
	}

	std::ostringstream o;
	o << "{"
	  << "\"upstream_max_materialized_at\":" << json_or_null(upstream_max)
	  << ",\"own_last_materialized_at\":" << json_or_null(own_last)
	  << ",\"missing_partition_count\":" << missing
	  << ",\"now\":" << JsonEscape(now_iso)
	  << ",\"freshness_lag_seconds\":"
	  << (row.freshness_lag_set ? std::to_string(row.freshness_lag_seconds) : string("null"))
	  << ",\"in_progress\":" << (in_progress ? "true" : "false")
	  << ",\"stored_intervals\":" << stored_intervals_json
	  << ",\"lookback\":" << row.lookback
	  << ",\"allow_partials\":" << (row.allow_partials ? "true" : "false");
	if (row.interval_start_set) {
		o << ",\"interval_start_ts\":" << row.interval_start_ts;
	}
	if (row.target_lag_set) {
		o << ",\"target_lag_seconds\":" << row.target_lag_seconds;
	}
	o << "}";
	return o.str();
}

struct EvalOutcome {
	bool condition_met = false;
	string reason;
};

static EvalOutcome EvaluateAutomationOnce(const AutomationRow &row, const string &ctx_json) {
	EvalOutcome out;
	bool ok = false;
	auto json = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_automation_evaluate(
		        reinterpret_cast<const uint8_t *>(row.condition_dsl.c_str()),
		        row.condition_dsl.size(),
		        reinterpret_cast<const uint8_t *>(ctx_json.c_str()),
		        ctx_json.size(),
		        op, ol);
	        },
	    ok);
	if (!ok) {
		out.reason = "evaluator error: " + json;
		return out;
	}
	auto doc = yyjson_ns::yyjson_read(json.c_str(), json.size(), 0);
	if (!doc) {
		out.reason = "evaluator returned invalid JSON";
		return out;
	}
	auto root = yyjson_ns::yyjson_doc_get_root(doc);
	auto met = yyjson_ns::yyjson_obj_get(root, "condition_met");
	auto reason = yyjson_ns::yyjson_obj_get(root, "reason");
	if (met) out.condition_met = yyjson_ns::yyjson_get_bool(met);
	if (reason) {
		const char *s = yyjson_ns::yyjson_get_str(reason);
		if (s) out.reason = string(s);
	}
	yyjson_ns::yyjson_doc_free(doc);
	return out;
}

// `PRAGMA orch_automation_status` — one row per automation-eligible asset
// with its most-recent evaluation result.
static string OrchAutomationStatusPragma(ClientContext &context,
                                          const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	(void)parameters;
	return "WITH latest AS ("
	       "  SELECT asset_name, evaluated_at, condition_met, reason "
	       "  FROM __orch__.automation_evaluations "
	       "  QUALIFY row_number() OVER (PARTITION BY asset_name "
	       "                             ORDER BY evaluated_at DESC) = 1"
	       ") "
	       "SELECT a.name AS asset_name, a.automation_condition, "
	       "       a.target_lag_seconds, "
	       "       l.condition_met AS last_condition_met, "
	       "       l.reason         AS last_reason, "
	       "       l.evaluated_at   AS last_evaluated_at "
	       "FROM __orch__.assets a "
	       "LEFT JOIN latest l ON l.asset_name = a.name "
	       "WHERE a.automation_condition IS NOT NULL "
	       "ORDER BY a.name;";
}

// `PRAGMA orch_automation_simulate('asset.name')` — dry-run: evaluate the
// stored condition right now against fresh DB state and return the result
// as a single-row SELECT *without* logging or enqueueing a run.
static string OrchAutomationSimulatePragma(ClientContext &context,
                                            const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException("orch_automation_simulate requires an asset name");
	}
	string name = parameters.values[0].GetValue<string>();
	Connection con(*context.db);
	auto rows = LoadAutomationAssets(con);
	AutomationRow *target = nullptr;
	for (auto &r : rows) {
		if (r.asset_name == name) { target = &r; break; }
	}
	if (!target) {
		std::ostringstream o;
		o << "SELECT " << SqlEscape(name) << " AS asset_name, "
		  << "false AS condition_met, "
		  << "'no automation condition registered' AS reason, "
		  << "NULL::VARCHAR AS condition_dsl;";
		return o.str();
	}
	auto now_iso = IsoNow();
	// Trim ISO trailing 'Z' so duckdb timestamps parse it; the FFI accepts
	// both forms but be consistent with how DuckDB stores timestamps.
	string now_for_ctx = now_iso;
	if (!now_for_ctx.empty() && now_for_ctx.back() == 'Z') {
		now_for_ctx.pop_back();
	}
	// IsoNow uses 'T' as the date/time separator; the evaluator accepts that.
	string ctx_json = BuildEvalContextJson(con, *target, now_for_ctx);
	auto outcome = EvaluateAutomationOnce(*target, ctx_json);

	std::ostringstream o;
	o << "SELECT " << SqlEscape(target->asset_name) << " AS asset_name, "
	  << (outcome.condition_met ? "true" : "false") << " AS condition_met, "
	  << SqlEscape(outcome.reason) << " AS reason, "
	  << SqlEscape(target->condition_dsl) << " AS condition_dsl;";
	return o.str();
}

// --- Sensor loop ---------------------------------------------------------
//
// The sensor is a single background thread per process; only one tick runs
// at a time. State is global because PRAGMAs don't carry instance handles.

static std::atomic<bool> g_sensor_running{false};
static std::atomic<bool> g_sensor_stop{false};
static std::atomic<int64_t> g_sensor_interval_seconds{30};
static std::mutex g_sensor_mutex;
static std::unique_ptr<std::thread> g_sensor_thread;
static std::atomic<DatabaseInstance *> g_sensor_db{nullptr};
static std::mutex g_sensor_status_mutex;
static string g_sensor_last_tick;
static int64_t g_sensor_last_evaluated = 0;
static int64_t g_sensor_last_triggered = 0;

static void SensorTickOnce(Connection &con) {
	auto rows = LoadAutomationAssets(con);
	int64_t evaluated = 0;
	int64_t triggered = 0;
	for (auto &row : rows) {
		auto now_iso = IsoNow();
		string now_for_ctx = now_iso;
		if (!now_for_ctx.empty() && now_for_ctx.back() == 'Z') {
			now_for_ctx.pop_back();
		}
		string ctx_json = BuildEvalContextJson(con, row, now_for_ctx);
		auto outcome = EvaluateAutomationOnce(row, ctx_json);
		evaluated++;

		// Log the evaluation.
		std::ostringstream ins;
		ins << "INSERT INTO __orch__.automation_evaluations "
		    << "(asset_name, evaluated_at, condition_met, reason) VALUES ("
		    << SqlEscape(row.asset_name) << ", current_timestamp, "
		    << (outcome.condition_met ? "true" : "false") << ", "
		    << SqlEscape(outcome.reason) << ");";
		auto r = con.Query(ins.str());
		if (r->HasError()) continue;

		if (!outcome.condition_met) continue;

		auto task_name = LookupDefiningTask(con, row.asset_name);
		if (task_name.empty()) continue;
		TaskRow task;
		try {
			task = LoadTaskRowByName(con, task_name);
		} catch (...) {
			continue;
		}

		// Phase 18: on_interval — iterate over each missing interval and run
		// one task per interval, then record it in __orch__.asset_intervals.
		bool is_interval = !row.interval_unit.empty() &&
		    row.condition_dsl.find("on_interval") != string::npos;
		if (is_interval) {
			bool ok_iv = false;
			auto iv_json = CallRustString(
			    [&](uint8_t **op, size_t *ol) {
				    return orch_missing_intervals_for(
				        reinterpret_cast<const uint8_t *>(row.condition_dsl.c_str()),
				        row.condition_dsl.size(),
				        reinterpret_cast<const uint8_t *>(ctx_json.c_str()),
				        ctx_json.size(),
				        op, ol);
			        },
			    ok_iv);
			if (!ok_iv || iv_json.empty() || iv_json == "[]") {
				// Fallback: run once without interval binding.
				auto uuid = con.Query("SELECT uuid()::VARCHAR")->Collection().GetValue(0, 0).ToString();
				RunSingleTask(con, task, uuid, string());
				triggered++;
				continue;
			}
			// Parse [[start_ts, end_ts], ...] array using yyjson. A hand-rolled
			// bracket scanner is tempting here, but it sees the outer array's
			// `[` as an interval start and drops the first real interval.
			auto parse_intervals = [&](const string &j) -> std::vector<std::pair<int64_t, int64_t>> {
				std::vector<std::pair<int64_t, int64_t>> result;
				auto doc = yyjson_ns::yyjson_read(j.c_str(), j.size(), 0);
				if (!doc) return result;
				auto root = yyjson_ns::yyjson_doc_get_root(doc);
				auto read_i64 = [](yyjson_ns::yyjson_val *v, int64_t &out) {
					if (!v) return false;
					if (yyjson_ns::yyjson_is_int(v)) {
						out = yyjson_ns::yyjson_get_int(v);
						return true;
					}
					if (yyjson_ns::yyjson_is_uint(v)) {
						out = (int64_t)yyjson_ns::yyjson_get_uint(v);
						return true;
					}
					return false;
				};
				if (root && yyjson_ns::yyjson_is_arr(root)) {
					size_t i, m;
					yyjson_ns::yyjson_val *pair;
					yyjson_arr_foreach(root, i, m, pair) {
						if (!pair || !yyjson_ns::yyjson_is_arr(pair)) continue;
						int64_t start_ts = 0;
						int64_t end_ts = 0;
						bool start_ok = false;
						bool end_ok = false;
						size_t pi, pm;
						yyjson_ns::yyjson_val *v;
						yyjson_arr_foreach(pair, pi, pm, v) {
							if (pi == 0) {
								start_ok = read_i64(v, start_ts);
							} else if (pi == 1) {
								end_ok = read_i64(v, end_ts);
								break;
							}
						}
						if (start_ok && end_ok && end_ts > start_ts) {
							result.emplace_back(start_ts, end_ts);
						}
					}
				}
				yyjson_ns::yyjson_doc_free(doc);
				return result;
			};
			auto intervals = parse_intervals(iv_json);
			// Contiguous batching (mirrors SQLMesh's scheduler
			// compute_interval_params): group adjacent missing intervals
			// into one task run covering [first.start, last.end), so a long
			// backfill is one execution per contiguous gap instead of one
			// per unit interval. Unit rows are still recorded individually
			// so restatement (DELETE of a single row) stays precise.
			size_t bi = 0;
			while (bi < intervals.size()) {
				size_t bj = bi + 1;
				while (bj < intervals.size() &&
				       intervals[bj].first == intervals[bj - 1].second) {
					bj++;
				}
				int64_t batch_start = intervals[bi].first;
				int64_t batch_end = intervals[bj - 1].second;
				auto uuid = con.Query("SELECT uuid()::VARCHAR")->Collection().GetValue(0, 0).ToString();
				// Interval bounds surface in the task SQL as
				// ${interval_start} / ${interval_end} (ISO UTC) and
				// ${interval_start_ts} / ${interval_end_ts} (epoch).
				bool run_ok = RunSingleTask(con, task, uuid, string(), "__default__",
				                            batch_start, batch_end);
				triggered++;
				// Record each unit interval with the real outcome. Failed
				// rows are excluded by BuildEvalContextJson (status =
				// 'success' filter) so the gap re-surfaces next tick, and
				// a later success INSERT OR REPLACEs the failed row.
				const char *iv_status = run_ok ? "success" : "failed";
				for (size_t k = bi; k < bj; k++) {
					std::ostringstream ins_iv;
					ins_iv << "INSERT OR REPLACE INTO __orch__.asset_intervals "
					       << "(asset_name, interval_unit, start_ts, end_ts, status, run_id) VALUES ("
					       << SqlEscape(row.asset_name) << ", "
					       << SqlEscape(row.interval_unit) << ", "
					       << intervals[k].first << ", " << intervals[k].second << ", '"
					       << iv_status << "', '" << uuid << "'::UUID);";
					con.Query(ins_iv.str());
				}
				bi = bj;
			}
		} else {
			// Non-interval condition: run once.
			auto pipeline_uuid =
			    con.Query("SELECT uuid()::VARCHAR")->Collection().GetValue(0, 0).ToString();
			RunSingleTask(con, task, pipeline_uuid, string());
			triggered++;
		}
	}
	std::lock_guard<std::mutex> lk(g_sensor_status_mutex);
	g_sensor_last_tick = IsoNow();
	g_sensor_last_evaluated = evaluated;
	g_sensor_last_triggered = triggered;
}

static void SensorThreadMain() {
	auto *db = g_sensor_db.load();
	if (!db) {
		g_sensor_running.store(false);
		return;
	}
	while (!g_sensor_stop.load()) {
		try {
			Connection con(*db);
			EnsureOrchSchema(con);
			SensorTickOnce(con);
		} catch (...) {
			// Sensor errors should never kill the loop; swallow and continue.
		}
		// Sleep in 1s chunks so stop is responsive.
		int64_t interval = g_sensor_interval_seconds.load();
		if (interval < 1) interval = 1;
		for (int64_t i = 0; i < interval && !g_sensor_stop.load(); i++) {
			std::this_thread::sleep_for(std::chrono::seconds(1));
		}
	}
	g_sensor_running.store(false);
}

static void OrchSensorStartPragma(ClientContext &context,
                                    const FunctionParameters &parameters) {
	(void)parameters;
	Connection con(*context.db);
	EnsureOrchSchema(con);

	std::lock_guard<std::mutex> lk(g_sensor_mutex);
	if (g_sensor_running.load()) {
		return; // idempotent
	}
	g_sensor_db.store(context.db.get());
	g_sensor_stop.store(false);
	g_sensor_running.store(true);
	// DuckDB's helper.hpp banishes std::make_unique (forces make_uniq).
	// std::thread isn't a DuckDB type, so use raw new + reset.
	g_sensor_thread.reset(new std::thread(SensorThreadMain));
}

static void OrchSensorStopPragma(ClientContext &context,
                                   const FunctionParameters &parameters) {
	(void)parameters;
	(void)context;
	std::unique_ptr<std::thread> th;
	{
		std::lock_guard<std::mutex> lk(g_sensor_mutex);
		g_sensor_stop.store(true);
		th = std::move(g_sensor_thread);
	}
	if (th && th->joinable()) {
		th->join();
	}
	g_sensor_running.store(false);
}

static string OrchSensorStatusPragma(ClientContext &context,
                                       const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	(void)parameters;
	string last_tick;
	int64_t evaluated = 0;
	int64_t triggered = 0;
	{
		std::lock_guard<std::mutex> lk(g_sensor_status_mutex);
		last_tick = g_sensor_last_tick;
		evaluated = g_sensor_last_evaluated;
		triggered = g_sensor_last_triggered;
	}
	bool running = g_sensor_running.load();
	int64_t interval = g_sensor_interval_seconds.load();
	std::ostringstream o;
	o << "SELECT " << (running ? "true" : "false") << " AS running, "
	  << interval << " AS interval_seconds, "
	  << (last_tick.empty() ? string("NULL::VARCHAR") : SqlEscape(last_tick))
	  << " AS last_tick, "
	  << evaluated << " AS last_evaluated, "
	  << triggered << " AS last_triggered;";
	return o.str();
}

// `PRAGMA orch_sensor_set_interval(N)` — change the polling interval in
// seconds. Takes effect at the next sleep boundary.
static void OrchSensorSetIntervalPragma(ClientContext &context,
                                          const FunctionParameters &parameters) {
	(void)context;
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException(
		    "orch_sensor_set_interval requires an integer seconds value");
	}
	int64_t n = parameters.values[0].GetValue<int64_t>();
	if (n < 1) n = 1;
	g_sensor_interval_seconds.store(n);
}

// Phase 18: `PRAGMA orch_restate('asset', 'from', 'to')` — SQLMesh-style
// restatement. Deletes stored interval rows overlapping [from, to) so the
// next sensor tick recomputes (and re-runs) them. `from` / `to` accept any
// string DuckDB can cast to TIMESTAMP ('2026-06-01', '2026-06-01 12:00:00').
static void OrchRestatePragma(ClientContext &context,
                                const FunctionParameters &parameters) {
	if (parameters.values.size() < 3 || parameters.values[0].IsNull() ||
	    parameters.values[1].IsNull() || parameters.values[2].IsNull()) {
		throw InvalidInputException(
		    "orch_restate requires ('asset_name', 'from_ts', 'to_ts')");
	}
	string asset = parameters.values[0].ToString();
	string from = parameters.values[1].ToString();
	string to = parameters.values[2].ToString();
	Connection con(*context.db);
	EnsureOrchSchema(con);
	std::ostringstream del;
	del << "DELETE FROM __orch__.asset_intervals "
	    << "WHERE asset_name = " << SqlEscape(asset)
	    << "  AND start_ts < epoch(" << SqlEscape(to) << "::TIMESTAMP)"
	    << "  AND end_ts > epoch(" << SqlEscape(from) << "::TIMESTAMP);";
	auto r = con.Query(del.str());
	if (r->HasError()) {
		throw InvalidInputException("orch_restate: " + r->GetError());
	}
}

// ========================================================================
// Phase 17: `CREATE DYNAMIC ASSET` SQL surface (Snowflake compatibility)
//
// SQL surface is **Option B** (pragma) — DuckDB's ParserExtension API is
// painful to ship cleanly inside a community extension. The Snowflake
// `CREATE DYNAMIC TABLE ... AS ...` syntax is reachable via the CLI
// `duck-orch dynamic create-from-sql <file>`, which regex-scans the file
// and calls `PRAGMA orch_create_dynamic_asset(...)` per block.
//
// Pragmas:
//   * orch_create_dynamic_asset(name, target_lag, sql)
//       Insert a synthesized __orch__.tasks + __orch__.assets row pair so
//       the Phase 15 sensor picks the asset up (automation_condition='eager').
//   * orch_dynamic_list
//       List all dynamic-asset rows (the subset of __orch__.assets where
//       automation_condition IS NOT NULL).
//   * orch_dynamic_refresh(asset)
//       Run the defining task right now, bypassing the sensor's throttle.
// ========================================================================

// Replace `.` with `_` so a dotted asset name like `analytics.user_stats`
// becomes a safe task identifier (`analytics_user_stats`). Other characters
// are left alone — the asset name is still SQL-escaped at insert time.
static string SanitizeTaskName(const string &asset_name) {
	string out;
	out.reserve(asset_name.size());
	for (char c : asset_name) {
		out.push_back(c == '.' ? '_' : c);
	}
	return out;
}

// Lower-case prefix probe. Used to decide whether to wrap a user SQL body
// in `CREATE OR REPLACE TABLE <asset> AS ...` or leave it as-is.
static bool StartsWithKeywordCi(const string &s, const char *kw) {
	size_t i = 0;
	while (i < s.size() && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r')) {
		i++;
	}
	size_t k = 0;
	while (kw[k] && i + k < s.size()) {
		char c = s[i + k];
		if (c >= 'a' && c <= 'z') c = (char)(c - 32);
		if (c != kw[k]) return false;
		k++;
	}
	return kw[k] == '\0';
}

// Wrap a bare `SELECT`/`WITH` body in `CREATE OR REPLACE TABLE <asset> AS ...`.
// If the body already starts with CREATE/INSERT/UPDATE we leave it intact —
// the user opted out of the auto-wrap.
static string WrapDynamicSql(const string &asset_name, const string &user_sql) {
	string body = user_sql;
	// strip leading whitespace for prefix probe; keep trailing semicolon.
	if (StartsWithKeywordCi(body, "SELECT") || StartsWithKeywordCi(body, "WITH")) {
		std::ostringstream o;
		o << "CREATE OR REPLACE TABLE " << asset_name << " AS " << body;
		return o.str();
	}
	return body;
}

// Parse a `@target_lag`-style duration string via the Rust FFI. Returns the
// value in seconds, or throws InvalidInputException on failure.
static int64_t ParseTargetLagSeconds(const string &raw) {
	bool ok = false;
	auto json = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_target_lag_parse(reinterpret_cast<const uint8_t *>(raw.c_str()),
		                                  raw.size(), op, ol);
	        },
	    ok);
	if (!ok) {
		throw InvalidInputException("orch_create_dynamic_asset: bad target_lag `" + raw +
		                             "`: " + json);
	}
	auto doc = yyjson_ns::yyjson_read(json.c_str(), json.size(), 0);
	if (!doc) {
		throw InvalidInputException(
		    "orch_create_dynamic_asset: target_lag returned invalid JSON");
	}
	int64_t secs = 0;
	auto root = yyjson_ns::yyjson_doc_get_root(doc);
	if (root) {
		auto sv = yyjson_ns::yyjson_obj_get(root, "seconds");
		if (sv) {
			if (yyjson_ns::yyjson_is_int(sv)) {
				secs = yyjson_ns::yyjson_get_int(sv);
			} else if (yyjson_ns::yyjson_is_uint(sv)) {
				secs = (int64_t)yyjson_ns::yyjson_get_uint(sv);
			}
		}
	}
	yyjson_ns::yyjson_doc_free(doc);
	if (secs <= 0) {
		throw InvalidInputException("orch_create_dynamic_asset: target_lag `" + raw +
		                             "` resolved to zero seconds");
	}
	return secs;
}

// Call `orch_extract_io` and pick the `inputs` array out. Outputs are
// determined by the caller (the asset name itself). Returns the inputs as
// a sorted vector. Best-effort: parse errors yield an empty list.
static std::vector<string> ExtractInputsFromSql(const string &sql) {
	std::vector<string> out;
	bool ok = false;
	auto json = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_extract_io(reinterpret_cast<const uint8_t *>(sql.c_str()),
		                            sql.size(), op, ol);
	        },
	    ok);
	if (!ok) return out;
	auto doc = yyjson_ns::yyjson_read(json.c_str(), json.size(), 0);
	if (!doc) return out;
	auto root = yyjson_ns::yyjson_doc_get_root(doc);
	auto inputs = yyjson_ns::yyjson_obj_get(root, "inputs");
	if (inputs && yyjson_ns::yyjson_is_arr(inputs)) {
		size_t i, m;
		yyjson_ns::yyjson_val *v;
		yyjson_arr_foreach(inputs, i, m, v) {
			const char *s = yyjson_ns::yyjson_get_str(v);
			if (s && *s) out.emplace_back(s);
		}
	}
	yyjson_ns::yyjson_doc_free(doc);
	return out;
}

// `PRAGMA orch_create_dynamic_asset(name, target_lag, sql)`
//
// Synthesizes a Phase 13 task + asset pair from a Snowflake-style dynamic
// declaration. The asset is given `automation_condition='eager()'` and the
// supplied `target_lag` so the Phase 15 sensor (`SensorTickOnce` at line
// ~2287, see commit 5883f47 "Phase 15: AutomationCondition + @target_lag +
// sensor loop") picks it up on the next tick.
//
// Returns a one-row SELECT summarizing the registration so the caller (CLI
// or DuckDB session) sees the wired-up details immediately.
static string OrchCreateDynamicAssetPragma(ClientContext &context,
                                            const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	if (parameters.values.size() < 3 || parameters.values[0].IsNull() ||
	    parameters.values[1].IsNull() || parameters.values[2].IsNull()) {
		throw InvalidInputException(
		    "orch_create_dynamic_asset requires (name, target_lag, sql)");
	}
	string asset_name = parameters.values[0].GetValue<string>();
	string target_lag_raw = parameters.values[1].GetValue<string>();
	string user_sql = parameters.values[2].GetValue<string>();
	if (asset_name.empty() || target_lag_raw.empty() || user_sql.empty()) {
		throw InvalidInputException(
		    "orch_create_dynamic_asset: name / target_lag / sql must all be non-empty");
	}

	int64_t target_lag_seconds = ParseTargetLagSeconds(target_lag_raw);
	string wrapped_sql = WrapDynamicSql(asset_name, user_sql);
	string task_name = SanitizeTaskName(asset_name);
	string code_version = ComputeCodeVersion(wrapped_sql);
	auto inputs = ExtractInputsFromSql(wrapped_sql);

	Connection con(*context.db);
	EnsureOrchSchema(con);

	std::ostringstream batch;

	// Render inputs/outputs as VARCHAR[] literals.
	auto render_list = [](const std::vector<string> &xs) -> string {
		std::ostringstream o;
		o << "[";
		bool first = true;
		for (auto &x : xs) {
			if (!first) o << ",";
			first = false;
			o << SqlEscape(x);
		}
		o << "]::VARCHAR[]";
		return o.str();
	};
	std::vector<string> outputs{asset_name};
	string inputs_lit = render_list(inputs);
	string outputs_lit = render_list(outputs);

	batch << "INSERT OR REPLACE INTO __orch__.tasks "
	      << "(name, description, owner, sql, inputs, outputs, depends_on, "
	      << "schedule_cron, retries, timeout_seconds, incremental_by, tags, "
	      << "file_path, partitions_json, params_json) VALUES ("
	      << SqlEscape(task_name) << ", "
	      << SqlEscape(string("dynamic asset: ") + asset_name) << ", "
	      << "NULL, "
	      << SqlEscape(wrapped_sql) << ", "
	      << inputs_lit << ", "
	      << outputs_lit << ", "
	      << "[]::VARCHAR[], "
	      << "NULL, 0, NULL, NULL, "
	      << "[]::VARCHAR[], "
	      << "NULL, NULL, NULL);\n";

	// Asset upsert. automation_condition is the canonical eager() DSL —
	// same shape Rust's `Task.automation_dsl` produces in Phase 15 so the
	// sensor's existing parser accepts it without any branch.
	batch << "INSERT INTO __orch__.assets "
	      << "(name, kind, location, group_name, owner, description, "
	      << "code_version, defined_by_task, tags, "
	      << "automation_condition, target_lag_seconds) VALUES ("
	      << SqlEscape(asset_name) << ", "
	      << SqlEscape(string("table")) << ", "
	      << "NULL, NULL, NULL, "
	      << SqlEscape(string("dynamic asset: ") + asset_name) << ", "
	      << SqlEscape(code_version) << ", "
	      << SqlEscape(task_name) << ", "
	      << "[]::VARCHAR[], "
	      << SqlEscape(string("eager()")) << ", "
	      << target_lag_seconds
	      << ") ON CONFLICT (name) DO UPDATE SET "
	      << "kind=EXCLUDED.kind, "
	      << "description=EXCLUDED.description, "
	      << "code_version=EXCLUDED.code_version, "
	      << "defined_by_task=EXCLUDED.defined_by_task, "
	      << "automation_condition=EXCLUDED.automation_condition, "
	      << "target_lag_seconds=EXCLUDED.target_lag_seconds;\n";

	// Project asset_edges from inputs × outputs, just like orch_register
	// does at the tail. Only Asset-to-Asset edges land; raw.* style source
	// tables that aren't registered as Assets are silently dropped.
	batch << "INSERT OR IGNORE INTO __orch__.asset_edges "
	      << "(upstream_asset, downstream_asset, via_task, edge_type) "
	      << "SELECT i.input, o.output, t.name, 'declared' "
	      << "FROM __orch__.tasks t, "
	      << "     UNNEST(t.inputs)  AS i(input), "
	      << "     UNNEST(t.outputs) AS o(output) "
	      << "WHERE t.name = " << SqlEscape(task_name)
	      << "  AND EXISTS (SELECT 1 FROM __orch__.assets a WHERE a.name = i.input) "
	      << "  AND EXISTS (SELECT 1 FROM __orch__.assets a WHERE a.name = o.output);\n";

	auto exec_result = con.Query(batch.str());
	if (exec_result->HasError()) {
		throw InvalidInputException("orch_create_dynamic_asset exec failed: " +
		                             exec_result->GetError());
	}

	// Single-row summary back to the caller: name, target_lag_seconds and the
	// detected upstream dependencies (a VARCHAR[]).
	std::ostringstream out;
	out << "SELECT " << SqlEscape(asset_name) << " AS name, "
	    << target_lag_seconds << "::BIGINT AS target_lag_seconds, "
	    << inputs_lit << " AS dependencies;";
	return out.str();
}

// `PRAGMA orch_dynamic_list` — every automation-driven asset (the set
// `CREATE DYNAMIC ASSET` produces), sorted by name. Reuses the Phase 15
// `automation_condition IS NOT NULL` filter so manually-declared
// `@automation eager` tasks show up alongside `CREATE DYNAMIC ASSET` ones.
static string OrchDynamicListPragma(ClientContext &context,
                                      const FunctionParameters &parameters) {
	EnsureAssetSchemaCheap(context);
	(void)parameters;
	return "SELECT name, target_lag_seconds, automation_condition, "
	       "defined_by_task "
	       "FROM __orch__.assets "
	       "WHERE automation_condition IS NOT NULL "
	       "ORDER BY name;";
}

// `PRAGMA orch_dynamic_refresh('asset.name')` — force-run the defining
// task immediately, ignoring the target_lag throttle. Mirrors the
// sensor's wire-up (`SensorTickOnce` -> `RunSingleTask`) but skips the
// `EvaluateAutomationOnce` step.
static void OrchDynamicRefreshPragma(ClientContext &context,
                                       const FunctionParameters &parameters) {
	Connection con(*context.db);
	EnsureOrchSchema(con);
	if (parameters.values.empty() || parameters.values[0].IsNull()) {
		throw InvalidInputException("orch_dynamic_refresh requires an asset name");
	}
	string asset = parameters.values[0].GetValue<string>();
	string task_name = LookupDefiningTask(con, asset);
	if (task_name.empty()) {
		throw InvalidInputException(
		    "orch_dynamic_refresh: no task defines asset `" + asset + "`");
	}
	auto task = LoadTaskRowByName(con, task_name);
	auto pipeline_uuid =
	    con.Query("SELECT uuid()::VARCHAR")->Collection().GetValue(0, 0).ToString();
	RunSingleTask(con, task, pipeline_uuid, string());
}

// ========================================================================
// Configuration callbacks
// ========================================================================

static void SetOlUrl(ClientContext &context, SetScope scope, Value &param) {
	auto v = param.GetValue<string>();
	orch_ol_set_url(reinterpret_cast<const uint8_t *>(v.c_str()), v.size());
}

static void SetOlApiKey(ClientContext &context, SetScope scope, Value &param) {
	auto v = param.GetValue<string>();
	orch_ol_set_api_key(reinterpret_cast<const uint8_t *>(v.c_str()), v.size());
}

static void SetOlDebug(ClientContext &context, SetScope scope, Value &param) {
	orch_ol_set_debug(param.GetValue<bool>() ? 1 : 0);
}

static void SetOrchNamespace(ClientContext &context, SetScope scope, Value &param) {
	g_orch_namespace = param.GetValue<string>();
}

static void SetOrchMaxParallel(ClientContext &context, SetScope scope, Value &param) {
	int n = (int)param.GetValue<int64_t>();
	if (n < 1) n = 1;
	g_max_parallel.store(n);
}

static void SetOrchCaptureInteractive(ClientContext &context, SetScope scope, Value &param) {
	g_capture_interactive.store(param.GetValue<bool>());
}

// ========================================================================
// OpenLineage event helpers
// ========================================================================

static string OlEventJson(const string &event_type, const string &event_time,
                          const string &run_id, const string &pipeline_run_id,
                          const string &job_namespace, const string &job_name,
                          const std::vector<OlDataset> &inputs,
                          const std::vector<OlDataset> &outputs,
                          const string &error_message) {
	std::ostringstream o;
	o << "{"
	  << "\"eventType\":" << JsonEscape(event_type)
	  << ",\"eventTime\":" << JsonEscape(event_time)
	  << ",\"producer\":\"https://github.com/nkwork9999/duck-orch\""
	  << ",\"schemaURL\":\"https://openlineage.io/spec/2-0-2/OpenLineage.json\""
	  << ",\"run\":{\"runId\":" << JsonEscape(run_id) << ",\"facets\":{";
	if (!pipeline_run_id.empty()) {
		o << "\"parent\":{\"_producer\":\"https://github.com/nkwork9999/duck-orch\","
		     "\"_schemaURL\":\"https://openlineage.io/spec/facets/1-0-0/ParentRunFacet.json\","
		     "\"run\":{\"runId\":" << JsonEscape(pipeline_run_id) << "},"
		     "\"job\":{\"namespace\":" << JsonEscape(job_namespace)
		  << ",\"name\":\"pipeline\"}}";
	}
	o << "}}"
	  << ",\"job\":{\"namespace\":" << JsonEscape(job_namespace)
	  << ",\"name\":" << JsonEscape(job_name) << ",\"facets\":{}}";
	o << ",\"inputs\":[";
	for (size_t i = 0; i < inputs.size(); i++) {
		if (i > 0) o << ",";
		o << "{\"namespace\":" << JsonEscape(inputs[i].ns)
		  << ",\"name\":" << JsonEscape(inputs[i].name) << "}";
	}
	o << "],\"outputs\":[";
	for (size_t i = 0; i < outputs.size(); i++) {
		if (i > 0) o << ",";
		o << "{\"namespace\":" << JsonEscape(outputs[i].ns)
		  << ",\"name\":" << JsonEscape(outputs[i].name) << "}";
	}
	o << "]}";
	(void)error_message;
	return o.str();
}

// Build a JSON schema map for the given input tables (table_name -> [columns]).
// Used by orch_extract_column_lineage to resolve SELECT *.
static string BuildSchemaJson(Connection &con, const std::vector<OlDataset> &tables) {
	std::ostringstream o;
	o << "{";
	bool first = true;
	for (const auto &t : tables) {
		auto r = con.Query("DESCRIBE " + t.name);
		if (r->HasError()) continue;
		if (!first) o << ",";
		first = false;
		o << JsonEscape(t.name) << ":[";
		bool first_col = true;
		for (idx_t i = 0; i < r->RowCount(); i++) {
			if (!first_col) o << ",";
			first_col = false;
			o << JsonEscape(r->Collection().GetValue(0, i).ToString());
		}
		o << "]";
	}
	o << "}";
	return o.str();
}

// Build the OpenLineage `columnLineage` facet object literal from the
// raw extractor JSON. Returns the inner facet body (without leading
// "columnLineage:" key) so callers can splice it into a larger event.
static string BuildColumnLineageFacet(const string &cl_extractor_json,
                                       const std::vector<OlDataset> &task_inputs) {
	// Map dataset name -> resolved namespace (already computed by ResolveDatasetNamespace
	// at task start, available in task_inputs).
	std::map<string, string> ns_lookup;
	for (auto &t : task_inputs) ns_lookup[t.name] = t.ns;

	auto doc = yyjson_ns::yyjson_read(cl_extractor_json.c_str(), cl_extractor_json.size(), 0);
	if (!doc) return "";
	auto root = yyjson_ns::yyjson_doc_get_root(doc);
	std::ostringstream o;
	o << "{\"_producer\":\"https://github.com/nkwork9999/duck-orch\","
	     "\"_schemaURL\":\"https://openlineage.io/spec/facets/1-1-0/ColumnLineageDatasetFacet.json\","
	     "\"fields\":{";
	bool first_field = true;
	if (root && yyjson_ns::yyjson_is_arr(root)) {
		size_t i, m;
		yyjson_ns::yyjson_val *res;
		yyjson_arr_foreach(root, i, m, res) {
			auto cols = yyjson_ns::yyjson_obj_get(res, "columns");
			if (!cols || !yyjson_ns::yyjson_is_arr(cols)) continue;
			size_t j, n;
			yyjson_ns::yyjson_val *col;
			yyjson_arr_foreach(cols, j, n, col) {
				auto out_field_v = yyjson_ns::yyjson_obj_get(col, "output_field");
				auto inputs = yyjson_ns::yyjson_obj_get(col, "inputs");
				if (!out_field_v || !inputs || !yyjson_ns::yyjson_is_arr(inputs)) continue;
				if (!first_field) o << ",";
				first_field = false;
				const char *of = yyjson_ns::yyjson_get_str(out_field_v);
				o << JsonEscape(of ? of : "") << ":{\"inputFields\":[";
				bool first_in = true;
				size_t k, p;
				yyjson_ns::yyjson_val *in;
				yyjson_arr_foreach(inputs, k, p, in) {
					auto in_ds_v = yyjson_ns::yyjson_obj_get(in, "dataset");
					auto in_field_v = yyjson_ns::yyjson_obj_get(in, "field");
					auto trans = yyjson_ns::yyjson_obj_get(in, "transformations");
					if (!in_ds_v || !in_field_v) continue;
					if (!first_in) o << ",";
					first_in = false;
					const char *ids = yyjson_ns::yyjson_get_str(in_ds_v);
					const char *fld = yyjson_ns::yyjson_get_str(in_field_v);
					string ns = "duckdb";
					auto it = ns_lookup.find(ids ? ids : "");
					if (it != ns_lookup.end()) ns = it->second;
					o << "{\"namespace\":" << JsonEscape(ns)
					  << ",\"name\":" << JsonEscape(ids ? ids : "")
					  << ",\"field\":" << JsonEscape(fld ? fld : "")
					  << ",\"transformations\":";
					if (trans && yyjson_ns::yyjson_is_arr(trans)) {
						o << yyjson_ns::yyjson_val_write(trans, 0, nullptr);
					} else {
						o << "[]";
					}
					o << "}";
				}
				o << "]}";
			}
		}
	}
	o << "}}";
	yyjson_ns::yyjson_doc_free(doc);
	return o.str();
}

// Use DuckDB's binder via Connection::Prepare() to discover the actual output
// columns of a SQL statement, including those produced by `SELECT *` over
// subqueries / views / CTEs that pure AST analysis can't expand.
//
// Returns an empty vector if Prepare fails (e.g. tables don't exist yet).
static std::vector<string> PrepareOutputColumns(Connection &con, const string &task_sql) {
	std::vector<string> names;
	// CREATE TABLE x AS SELECT ... — strip the prefix and prepare just the SELECT,
	// because prepare on a CREATE statement returns no result columns.
	string sql_to_prepare = task_sql;
	auto skip_ws = [](const string &s, size_t i) {
		while (i < s.size() && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r')) i++;
		return i;
	};
	auto starts_with_ci = [](const string &s, size_t i, const char *kw) {
		size_t j = 0;
		while (kw[j] && i + j < s.size()) {
			char c = s[i + j];
			if (c >= 'a' && c <= 'z') c = (char)(c - 32);
			if (c != kw[j]) return false;
			j++;
		}
		return kw[j] == '\0';
	};
	size_t i = skip_ws(task_sql, 0);
	if (starts_with_ci(task_sql, i, "CREATE")) {
		// Skip until "AS" and prepare from there
		auto pos = task_sql.find(" AS ");
		if (pos == string::npos) pos = task_sql.find(" as ");
		if (pos != string::npos) {
			sql_to_prepare = task_sql.substr(pos + 4);
		} else {
			return names; // CREATE TABLE without AS, no columns to derive
		}
	} else if (starts_with_ci(task_sql, i, "INSERT")) {
		// Skip "INSERT INTO <tbl>" and prepare from the SELECT
		auto pos_select = task_sql.find("SELECT");
		if (pos_select == string::npos) pos_select = task_sql.find("select");
		if (pos_select != string::npos) {
			sql_to_prepare = task_sql.substr(pos_select);
		}
	}
	try {
		auto stmt = con.Prepare(sql_to_prepare);
		if (stmt && !stmt->HasError()) {
			for (const auto &name : stmt->GetNames()) {
				names.push_back(name.GetIdentifierName());
			}
		}
	} catch (...) {
	}
	return names;
}

// Insert column lineage rows for a successful task. Returns the raw extractor
// JSON so callers (e.g. OpenLineage emitter) can build a facet from it.
static string RecordColumnLineage(Connection &con, const string &task_sql,
                                   const string &task_name,
                                   const std::vector<OlDataset> &task_inputs) {
	string schema_json = BuildSchemaJson(con, task_inputs);
	bool ok = false;
	auto cl_json = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_extract_column_lineage(
		        reinterpret_cast<const uint8_t *>(task_sql.c_str()), task_sql.size(),
		        reinterpret_cast<const uint8_t *>(schema_json.c_str()), schema_json.size(),
		        op, ol);
	        },
	    ok);
	if (!ok || cl_json.empty()) return string();

	auto doc = yyjson_ns::yyjson_read(cl_json.c_str(), cl_json.size(), 0);
	if (!doc) return string();
	auto root = yyjson_ns::yyjson_doc_get_root(doc);
	if (!root || !yyjson_ns::yyjson_is_arr(root)) {
		yyjson_ns::yyjson_doc_free(doc);
		return string();
	}
	con.Query("DELETE FROM __orch__.column_lineage WHERE via_task = " + SqlEscape(task_name));

	std::ostringstream batch;
	bool any = false;
	size_t i, m;
	yyjson_ns::yyjson_val *res;
	yyjson_arr_foreach(root, i, m, res) {
		auto out_ds_v = yyjson_ns::yyjson_obj_get(res, "output_dataset");
		auto cols = yyjson_ns::yyjson_obj_get(res, "columns");
		if (!out_ds_v || !cols || !yyjson_ns::yyjson_is_arr(cols)) continue;
		string dst_dataset = yyjson_ns::yyjson_get_str(out_ds_v) ? yyjson_ns::yyjson_get_str(out_ds_v) : "";
		size_t j, n;
		yyjson_ns::yyjson_val *col;
		yyjson_arr_foreach(cols, j, n, col) {
			auto out_field_v = yyjson_ns::yyjson_obj_get(col, "output_field");
			auto inputs = yyjson_ns::yyjson_obj_get(col, "inputs");
			if (!out_field_v || !inputs || !yyjson_ns::yyjson_is_arr(inputs)) continue;
			string dst_column = yyjson_ns::yyjson_get_str(out_field_v) ? yyjson_ns::yyjson_get_str(out_field_v) : "";
			size_t k, p;
			yyjson_ns::yyjson_val *in;
			yyjson_arr_foreach(inputs, k, p, in) {
				auto in_ds_v = yyjson_ns::yyjson_obj_get(in, "dataset");
				auto in_field_v = yyjson_ns::yyjson_obj_get(in, "field");
				auto trans = yyjson_ns::yyjson_obj_get(in, "transformations");
				if (!in_ds_v || !in_field_v) continue;
				string src_dataset = yyjson_ns::yyjson_get_str(in_ds_v) ? yyjson_ns::yyjson_get_str(in_ds_v) : "";
				string src_column = yyjson_ns::yyjson_get_str(in_field_v) ? yyjson_ns::yyjson_get_str(in_field_v) : "";
				string kind = "DIRECT", subtype = "IDENTITY", desc;
				if (trans && yyjson_ns::yyjson_is_arr(trans)) {
					size_t l, q;
					yyjson_ns::yyjson_val *t;
					yyjson_arr_foreach(trans, l, q, t) {
						auto k_v = yyjson_ns::yyjson_obj_get(t, "type");
						auto s_v = yyjson_ns::yyjson_obj_get(t, "subtype");
						auto d_v = yyjson_ns::yyjson_obj_get(t, "description");
						if (k_v && yyjson_ns::yyjson_get_str(k_v)) kind = yyjson_ns::yyjson_get_str(k_v);
						if (s_v && yyjson_ns::yyjson_get_str(s_v)) subtype = yyjson_ns::yyjson_get_str(s_v);
						if (d_v && yyjson_ns::yyjson_get_str(d_v)) desc = yyjson_ns::yyjson_get_str(d_v);
						break; // first transformation only for the row
					}
				}
				if (any) batch << ",";
				else batch << "INSERT INTO __orch__.column_lineage (src_dataset, src_column, dst_dataset, dst_column, via_task, transform_kind, subtype, description) VALUES ";
				batch << "(" << SqlEscape(src_dataset) << ", " << SqlEscape(src_column) << ", "
				      << SqlEscape(dst_dataset) << ", " << SqlEscape(dst_column) << ", "
				      << SqlEscape(task_name) << ", " << SqlEscape(kind) << ", " << SqlEscape(subtype)
				      << ", " << SqlEscape(desc) << ")";
				any = true;
			}
		}
	}
	yyjson_ns::yyjson_doc_free(doc);
	if (any) {
		batch << ";";
		auto r = con.Query(batch.str());
		if (r->HasError()) {
			Printer::Print("[duckorch] column_lineage insert failed: " + r->GetError());
		}
	}

	// Prepare-based fallback: discover output columns the AST extractor couldn't
	// resolve (subquery / view / CTE wildcards). Insert placeholder rows so
	// downstream consumers at least know the output column names exist.
	auto prepare_cols = PrepareOutputColumns(con, task_sql);
	if (!prepare_cols.empty()) {
		// Find which columns we already have lineage for (per dst_column)
		std::set<string> already_covered;
		auto existing = con.Query(
		    "SELECT DISTINCT dst_column FROM __orch__.column_lineage WHERE via_task = " +
		    SqlEscape(task_name));
		if (!existing->HasError()) {
			for (idx_t i2 = 0; i2 < existing->RowCount(); i2++) {
				already_covered.insert(existing->Collection().GetValue(0, i2).ToString());
			}
		}
		string dst_dataset_for_unresolved;
		// pull the first output dataset from the extractor JSON for placeholder rows
		auto doc2 = yyjson_ns::yyjson_read(cl_json.c_str(), cl_json.size(), 0);
		if (doc2) {
			auto root2 = yyjson_ns::yyjson_doc_get_root(doc2);
			if (root2 && yyjson_ns::yyjson_is_arr(root2) && yyjson_ns::yyjson_arr_size(root2) > 0) {
				auto first = yyjson_ns::yyjson_arr_get(root2, 0);
				auto dsv = yyjson_ns::yyjson_obj_get(first, "output_dataset");
				if (dsv && yyjson_ns::yyjson_get_str(dsv)) {
					dst_dataset_for_unresolved = yyjson_ns::yyjson_get_str(dsv);
				}
			}
			yyjson_ns::yyjson_doc_free(doc2);
		}
		std::ostringstream extra;
		bool any_extra = false;
		for (auto &col : prepare_cols) {
			if (already_covered.count(col) > 0) continue;
			if (!any_extra) {
				extra << "INSERT INTO __orch__.column_lineage "
				      << "(src_dataset, src_column, dst_dataset, dst_column, via_task, "
				      << "transform_kind, subtype, description) VALUES ";
			} else {
				extra << ",";
			}
			any_extra = true;
			extra << "(" << SqlEscape("__unresolved__") << ", " << SqlEscape("") << ", "
			      << SqlEscape(dst_dataset_for_unresolved) << ", " << SqlEscape(col) << ", "
			      << SqlEscape(task_name) << ", " << SqlEscape("INDIRECT") << ", "
			      << SqlEscape("TRANSFORMATION") << ", "
			      << SqlEscape("output column found via Connection::Prepare(); source unresolved by static AST")
			      << ")";
		}
		if (any_extra) {
			extra << ";";
			auto rr = con.Query(extra.str());
			if (rr->HasError()) {
				Printer::Print("[duckorch] prepare fallback insert failed: " + rr->GetError());
			}
		}
	}

	return cl_json;
}

// Phase 9 + DuckLake: resolve OpenLineage `namespace` for a dataset.
// If the table_name's catalog has a `data_path` tag (DuckLake convention,
// e.g. "s3://my-bucket/lake"), use that as the namespace so cross-engine
// observers can correlate events. Otherwise fall back to g_orch_namespace.
static string ResolveDatasetNamespace(ClientContext &context, const string &table_name) {
	auto first_dot = table_name.find('.');
	if (first_dot == string::npos) {
		return g_orch_namespace;
	}
	string maybe_catalog = table_name.substr(0, first_dot);
	try {
		auto &catalog = Catalog::GetCatalog(context, Identifier(maybe_catalog));
		if (catalog.IsSystemCatalog() || catalog.IsTemporaryCatalog()) {
			return g_orch_namespace;
		}
		auto &attached_db = catalog.GetAttached();
		if (attached_db.tags.find("data_path") != attached_db.tags.end()) {
			string path = attached_db.tags["data_path"];
			if (!path.empty() && path.back() == '/') path.pop_back();
			if (!path.empty()) return path;
		}
	} catch (...) {
		// catalog lookup failed — fall through to default
	}
	return g_orch_namespace;
}

static void EmitOlEvent(const string &json) {
	orch_ol_emit(reinterpret_cast<const uint8_t *>(json.c_str()), json.size());
}

// ========================================================================
// OptimizerExtension: capture column lineage for ad-hoc / dynamic SQL
// ========================================================================
//
// pre_optimize_function fires for every successfully-parsed query. We use
// ClientContext::GetCurrentQuery() to retrieve the original SQL text, then
// reuse our sqlparser-rs based extractor. Disabled by default; toggled via
// SET orch_capture_interactive=true.
//
// PreparedStatements have no original SQL at execute-time, so they fall back
// to "no lineage emitted" (same limitation as plan-only observers).

static void OrchPreOptimize(OptimizerExtensionInput &input,
                             unique_ptr<LogicalOperator> &plan) {
	if (!g_capture_interactive.load() || g_inside_capture) return;
	if (!plan) return;
	string query;
	try {
		query = input.context.GetCurrentQuery();
	} catch (...) {
		return; // PreparedStatement etc.
	}
	if (query.empty()) return;
	if (query.size() < 20) return;
	if (query.find("__orch__") != string::npos) return;

	auto is_writeish = [](const string &q) {
		size_t i = 0;
		while (i < q.size() && (q[i] == ' ' || q[i] == '\t' || q[i] == '\n' || q[i] == '\r')) i++;
		auto starts_with = [&](const char *kw) {
			size_t j = 0;
			while (kw[j] && i + j < q.size()) {
				char c = q[i + j];
				if (c >= 'a' && c <= 'z') c = (char)(c - 32);
				if (c != kw[j]) return false;
				j++;
			}
			return kw[j] == '\0';
		};
		return starts_with("INSERT") || starts_with("CREATE") || starts_with("UPDATE")
		       || starts_with("REPLACE");
	};
	if (!is_writeish(query)) return;

	g_inside_capture = true;
	try {
		Connection con(*input.context.db);
		std::vector<OlDataset> empty_inputs;
		(void)RecordColumnLineage(con, query, "__interactive__", empty_inputs);
	} catch (...) {
	}
	g_inside_capture = false;
}

// ========================================================================
// Phase 19: JSON ingestion
//
// Pragmas:
//   orch_ingest_preview(path, target)     plan only, writes nothing
//   orch_ingest_run(path, target, ...)    normalize a file source and load it
//   orch_ingest_http(url, target, ...)    fetch a paginated API, then load it
//   orch_ingest_state()                   resume cursors per source/resource
//   orch_ingest_reset(source, resource)   forget a cursor
//
// Named parameters shared by run and http:
//   disposition  'append' (default) | 'replace' | 'merge'
//   primary_key  required by merge; comma-separated for a composite key
//   max_nesting  depth at which arrays stop becoming child tables (default 3)
//
// Type inference is DuckDB's: the source is wrapped in a temp view over
// read_json and DESCRIBEd, and only the resulting type strings cross into
// Rust. Nothing here parses JSON records itself.
// ========================================================================

// Frees a yyjson doc on any exit path, including the throws below.
struct YyDocGuard {
	yyjson_ns::yyjson_doc *doc;
	~YyDocGuard() {
		if (doc) {
			yyjson_ns::yyjson_doc_free(doc);
		}
	}
};

static const char *kIngestSrcView = "__orch_ingest_src";
static const int64_t kIngestMaxNesting = 3;

struct IngestColumn {
	string name;
	string type;
};

// One dataset's ledger rows, buffered until the data transaction commits.
struct LedgerWrite {
	string dataset;
	string parent_dataset;
	string hash;
	string columns_json;
	int64_t version = 1;
	bool new_version = false;
	// kind, column, from, to, ddl
	std::vector<std::array<string, 5>> changes;
};

// What one load did. Returned by IngestLoadPath so both the file and the HTTP
// entry points report the same thing.
struct IngestResult {
	int64_t tables_written = 0;
	int64_t rows_inserted = 0;
	int64_t rows_deleted = 0;
	int64_t schema_changes = 0;
	string root_dataset;
	std::vector<string> datasets;
	std::vector<string> parents; // parallel to datasets; empty for the root
};

// DESCRIBE a relation. `exists` comes back false when the relation is absent,
// which is how a first-ever load is told apart from a repeat load.
static std::vector<IngestColumn> DescribeRelation(Connection &con, const string &relation,
                                                   bool &exists) {
	std::vector<IngestColumn> cols;
	auto r = con.Query("DESCRIBE " + relation);
	if (!r || r->HasError()) {
		exists = false;
		return cols;
	}
	exists = true;
	for (idx_t i = 0; i < r->RowCount(); i++) {
		IngestColumn c;
		c.name = r->Collection().GetValue(0, i).ToString();
		c.type = r->Collection().GetValue(1, i).ToString();
		cols.push_back(c);
	}
	return cols;
}

static string IngestColumnsToJson(const std::vector<IngestColumn> &cols) {
	std::ostringstream oss;
	oss << "[";
	for (size_t i = 0; i < cols.size(); i++) {
		if (i) oss << ",";
		oss << "{\"name\":" << JsonEscape(cols[i].name) << ",\"type\":"
		    << JsonEscape(cols[i].type) << "}";
	}
	oss << "]";
	return oss.str();
}

static string IngestStringsToJson(const std::vector<string> &items) {
	std::ostringstream oss;
	oss << "[";
	for (size_t i = 0; i < items.size(); i++) {
		if (i) oss << ",";
		oss << JsonEscape(items[i]);
	}
	oss << "]";
	return oss.str();
}

// Stable fingerprint of a table's shape, used to decide whether the ledger
// needs a new version row.
static string IngestSchemaHash(const std::vector<IngestColumn> &cols) {
	std::ostringstream canon;
	for (auto &c : cols) {
		canon << c.name << ' ' << c.type << '\n';
	}
	return ComputeCodeVersion(canon.str());
}

static string IngestTrim(const string &s) {
	size_t b = s.find_first_not_of(" \t\n\r");
	if (b == string::npos) {
		return string();
	}
	size_t e = s.find_last_not_of(" \t\n\r");
	return s.substr(b, e - b + 1);
}

static string IngestQuoteIdent(const string &s) {
	string out = "\"";
	for (char c : s) {
		out += (c == '"') ? "\"\"" : string(1, c);
	}
	out += "\"";
	return out;
}

// The row number is what makes `_orch_id` derivable without hashing row
// content — a content hash would change every id whenever a column appeared.
static void CreateIngestSourceView(Connection &con, const string &path) {
	std::ostringstream sql;
	sql << "CREATE OR REPLACE TEMP VIEW " << kIngestSrcView
	    << " AS SELECT *, row_number() OVER () AS \"__orch_rn\" FROM read_json("
	    << SqlEscape(path) << ", union_by_name = true, sample_size = -1)";
	auto r = con.Query(sql.str());
	if (r->HasError()) {
		throw InvalidInputException("orch_ingest: cannot read " + path + ": " + r->GetError());
	}
}

static void DropIngestSourceView(Connection &con) {
	con.Query(string("DROP VIEW IF EXISTS ") + kIngestSrcView);
}

static string BuildIngestPlanJson(Connection &con, const string &target, const string &load_id,
                                   int64_t max_nesting) {
	bool exists = false;
	auto cols = DescribeRelation(con, kIngestSrcView, exists);
	if (!exists) {
		throw InvalidInputException("orch_ingest: source view could not be described");
	}
	std::ostringstream spec;
	spec << "{\"target\":" << JsonEscape(target) << ",\"source_relation\":\""
	     << kIngestSrcView << "\",\"load_id\":" << JsonEscape(load_id)
	     << ",\"row_key\":\"__orch_rn\",\"max_nesting\":" << max_nesting
	     << ",\"columns\":" << IngestColumnsToJson(cols) << "}";
	string spec_json = spec.str();

	bool ok = false;
	auto plan = CallRustString(
	    [&](uint8_t **op, size_t *ol) {
		    return orch_ingest_plan(reinterpret_cast<const uint8_t *>(spec_json.c_str()),
		                             spec_json.size(), op, ol);
	        },
	    ok);
	if (!ok) {
		throw InvalidInputException("orch_ingest: plan failed: " + plan);
	}
	return plan;
}

static string IngestJsonStr(yyjson_ns::yyjson_val *obj, const char *key) {
	auto v = yyjson_ns::yyjson_obj_get(obj, key);
	if (!v || !yyjson_ns::yyjson_is_str(v)) {
		return string();
	}
	return string(yyjson_ns::yyjson_get_str(v));
}

static int64_t IngestJsonInt(yyjson_ns::yyjson_val *obj, const char *key) {
	auto v = yyjson_ns::yyjson_obj_get(obj, key);
	if (!v) return 0;
	if (yyjson_ns::yyjson_is_int(v)) return yyjson_ns::yyjson_get_int(v);
	if (yyjson_ns::yyjson_is_uint(v)) return (int64_t)yyjson_ns::yyjson_get_uint(v);
	return 0;
}

static bool IngestJsonBool(yyjson_ns::yyjson_val *obj, const char *key) {
	auto v = yyjson_ns::yyjson_obj_get(obj, key);
	return v && yyjson_ns::yyjson_is_true(v);
}

// Collect a JSON array of strings into a message, for error reporting.
static string IngestJoinErrors(yyjson_ns::yyjson_val *arr) {
	std::ostringstream em;
	if (!arr || !yyjson_ns::yyjson_is_arr(arr)) {
		return string();
	}
	size_t i, max;
	yyjson_ns::yyjson_val *e;
	yyjson_arr_foreach(arr, i, max, e) {
		const char *s = yyjson_ns::yyjson_get_str(e);
		if (s) em << (i ? "; " : "") << s;
	}
	return em.str();
}

static void IngestExec(Connection &con, const string &sql, const string &what) {
	auto r = con.Query(sql);
	if (r->HasError()) {
		throw InvalidInputException("orch_ingest: " + what + " failed: " + r->GetError() +
		                            "\n  SQL: " + sql);
	}
}

// Run a statement and return the row count DuckDB reports for it.
static int64_t IngestExecCount(Connection &con, const string &sql, const string &what) {
	auto r = con.Query(sql);
	if (r->HasError()) {
		throw InvalidInputException("orch_ingest: " + what + " failed: " + r->GetError() +
		                            "\n  SQL: " + sql);
	}
	if (r->RowCount() > 0) {
		return r->Collection().GetValue(0, 0).GetValue<int64_t>();
	}
	return 0;
}

static string IngestNamedStr(const FunctionParameters &parameters, const char *key,
                              const string &fallback) {
	auto it = parameters.named_parameters.find(key);
	if (it == parameters.named_parameters.end() || it->second.IsNull()) {
		return fallback;
	}
	return it->second.ToString();
}

static int64_t IngestNamedInt(const FunctionParameters &parameters, const char *key,
                               int64_t fallback) {
	auto it = parameters.named_parameters.find(key);
	if (it == parameters.named_parameters.end() || it->second.IsNull()) {
		return fallback;
	}
	return it->second.GetValue<int64_t>();
}

// ------------------------------------------------------------------------
// The load itself: normalize `path` into `target` and enforce `disposition`.
// Everything happens inside one transaction, so a schema change that cannot
// be absorbed leaves the tables untouched.
// ------------------------------------------------------------------------
static IngestResult IngestLoadPath(Connection &con, const string &path, const string &target,
                                    const string &disposition, const string &primary_key,
                                    int64_t max_nesting, const string &load_id) {
	IngestResult result;

	CreateIngestSourceView(con, path);
	string plan_json = BuildIngestPlanJson(con, target, load_id, max_nesting);

	auto doc = yyjson_ns::yyjson_read(plan_json.c_str(), plan_json.size(), 0);
	if (!doc) {
		throw InvalidInputException("orch_ingest: invalid plan JSON");
	}
	YyDocGuard doc_guard{doc};
	auto root = yyjson_ns::yyjson_doc_get_root(doc);

	string catalog_name = IngestJsonStr(root, "catalog");
	string schema_name = IngestJsonStr(root, "schema");
	if (!schema_name.empty()) {
		string qualified_schema = catalog_name.empty()
		                              ? IngestQuoteIdent(schema_name)
		                              : IngestQuoteIdent(catalog_name) + "." +
		                                    IngestQuoteIdent(schema_name);
		IngestExec(con, "CREATE SCHEMA IF NOT EXISTS " + qualified_schema, "schema creation");
	}

	// Dataset keys carry catalog and schema so two destinations can hold
	// same-named tables without colliding in the ledger.
	string prefix;
	if (!catalog_name.empty()) prefix += catalog_name + ".";
	if (!schema_name.empty()) prefix += schema_name + ".";
	auto tables = yyjson_ns::yyjson_obj_get(root, "tables");
	std::map<string, std::pair<bool, std::vector<IngestColumn>>> existing_tables;
	if (tables && yyjson_ns::yyjson_is_arr(tables)) {
		size_t ti, tmax;
		yyjson_ns::yyjson_val *t;
		yyjson_arr_foreach(tables, ti, tmax, t) {
			string qualified = IngestJsonStr(t, "qualified");
			bool exists = false;
			auto columns = DescribeRelation(con, qualified, exists);
			existing_tables.emplace(std::move(qualified), std::make_pair(exists, std::move(columns)));
		}
	}

	IngestExec(con, "BEGIN TRANSACTION", "transaction start");

	string root_qualified;
	std::vector<std::array<string, 2>> prune_tables; // qualified, depth
	std::vector<LedgerWrite> ledger;

	if (tables && yyjson_ns::yyjson_is_arr(tables)) {
		size_t ti, tmax;
		yyjson_ns::yyjson_val *t;
		yyjson_arr_foreach(tables, ti, tmax, t) {
			string tname = IngestJsonStr(t, "name");
			string qualified = IngestJsonStr(t, "qualified");
			string parent = IngestJsonStr(t, "parent");
			int64_t depth = IngestJsonInt(t, "depth");
			string dataset = prefix + tname;
			string parent_dataset = parent.empty() ? string() : prefix + parent;
			string create_sql = IngestJsonStr(t, "create_sql");
			string insert_sql = IngestJsonStr(t, "insert_sql");

			if (depth == 0) {
				root_qualified = qualified;
				result.root_dataset = dataset;
			}
			{
				std::array<string, 2> pt;
				pt[0] = qualified;
				pt[1] = std::to_string(depth);
				prune_tables.push_back(pt);
			}
			result.datasets.push_back(dataset);
			result.parents.push_back(parent_dataset);

			auto cols_val = yyjson_ns::yyjson_obj_get(t, "columns");
			size_t cl = 0;
			char *cols_raw = cols_val ? yyjson_ns::yyjson_val_write(cols_val, 0, &cl) : nullptr;
			string new_cols_json = cols_raw ? string(cols_raw, cl) : string("[]");
			if (cols_raw) free(cols_raw);

			auto &old_table = existing_tables.at(qualified);
			bool exists = old_table.first;
			auto &old_cols = old_table.second;

			// kind, column, from, to, ddl
			std::vector<std::array<string, 5>> changes;

			if (!exists) {
				IngestExec(con, create_sql, "create " + tname);
				changes.push_back({"table_created", "", "", "", create_sql});
			} else {
				std::ostringstream dspec;
				dspec << "{\"table\":" << JsonEscape(qualified) << ",\"old\":"
				      << IngestColumnsToJson(old_cols) << ",\"new\":" << new_cols_json << "}";
				string dspec_json = dspec.str();
				bool dok = false;
				auto diff_json = CallRustString(
				    [&](uint8_t **op, size_t *ol) {
					    return orch_ingest_schema_diff(
					        reinterpret_cast<const uint8_t *>(dspec_json.c_str()),
					        dspec_json.size(), op, ol);
				        },
				    dok);
				if (!dok) {
					throw InvalidInputException("orch_ingest: schema diff failed: " + diff_json);
				}
				auto ddoc = yyjson_ns::yyjson_read(diff_json.c_str(), diff_json.size(), 0);
				if (!ddoc) {
					throw InvalidInputException("orch_ingest: invalid diff JSON");
				}
				YyDocGuard ddoc_guard{ddoc};
				auto droot = yyjson_ns::yyjson_doc_get_root(ddoc);

				string errs = IngestJoinErrors(yyjson_ns::yyjson_obj_get(droot, "errors"));
				if (!errs.empty()) {
					throw InvalidInputException(
					    "orch_ingest: schema change cannot be absorbed: " + errs);
				}

				auto chs = yyjson_ns::yyjson_obj_get(droot, "changes");
				if (chs && yyjson_ns::yyjson_is_arr(chs)) {
					size_t chi, chmax;
					yyjson_ns::yyjson_val *ch;
					yyjson_arr_foreach(chs, chi, chmax, ch) {
						string ddl = IngestJsonStr(ch, "ddl");
						if (!ddl.empty()) {
							IngestExec(con, ddl, "schema evolution on " + tname);
						}
						changes.push_back({IngestJsonStr(ch, "kind"), IngestJsonStr(ch, "column"),
						                   IngestJsonStr(ch, "from"), IngestJsonStr(ch, "to"), ddl});
					}
				}
			}

			result.rows_inserted += IngestExecCount(con, insert_sql, "insert into " + tname);
			result.tables_written++;

			// Ledger: a new version only when the shape actually moved.
			// Reads are fine inside the transaction; the writes are deferred
			// until after COMMIT because DuckDB refuses to let one transaction
			// write to two catalogs, and the target may live in an attached
			// lakehouse while `__orch__` lives in the local file.
			bool post_ok = false;
			auto post_cols = DescribeRelation(con, qualified, post_ok);
			LedgerWrite lw;
			lw.dataset = dataset;
			lw.parent_dataset = parent_dataset;
			lw.hash = IngestSchemaHash(post_cols);
			lw.columns_json = IngestColumnsToJson(post_cols);
			lw.version = 1;
			lw.changes = changes;
			string prev_hash;
			{
				std::ostringstream s;
				s << "SELECT version, schema_hash FROM __orch__.ingest_schemas WHERE dataset = "
				  << SqlEscape(dataset) << " ORDER BY version DESC LIMIT 1";
				auto r = con.Query(s.str());
				if (!r->HasError() && r->RowCount() > 0) {
					lw.version = r->Collection().GetValue(0, 0).GetValue<int64_t>();
					prev_hash = r->Collection().GetValue(1, 0).ToString();
				}
			}
			lw.new_version = prev_hash.empty() || prev_hash != lw.hash;
			if (lw.new_version && !prev_hash.empty()) {
				lw.version += 1;
			}
			ledger.push_back(lw);
			result.schema_changes += (int64_t)changes.size();
		}
	}

	// ---- write disposition ------------------------------------------------
	if (!root_qualified.empty()) {
		bool root_ok = false;
		auto root_cols = DescribeRelation(con, root_qualified, root_ok);
		std::vector<string> root_names;
		for (auto &c : root_cols) {
			root_names.push_back(c.name);
		}
		std::vector<string> key_cols;
		{
			string cur;
			for (char c : primary_key) {
				if (c == ',') {
					if (!cur.empty()) key_cols.push_back(IngestTrim(cur));
					cur.clear();
				} else {
					cur += c;
				}
			}
			if (!cur.empty()) key_cols.push_back(IngestTrim(cur));
		}

		std::ostringstream ps;
		ps << "{\"disposition\":" << JsonEscape(disposition) << ",\"load_id\":"
		   << JsonEscape(load_id) << ",\"root\":" << JsonEscape(root_qualified) << ",\"tables\":[";
		for (size_t i = 0; i < prune_tables.size(); i++) {
			if (i) ps << ",";
			ps << "{\"qualified\":" << JsonEscape(prune_tables[i][0]) << ",\"depth\":"
			   << prune_tables[i][1] << "}";
		}
		ps << "],\"primary_key\":" << IngestStringsToJson(key_cols)
		   << ",\"root_columns\":" << IngestStringsToJson(root_names) << "}";
		string ps_json = ps.str();

		bool pok = false;
		auto prune_json = CallRustString(
		    [&](uint8_t **op, size_t *ol) {
			    return orch_ingest_prune(reinterpret_cast<const uint8_t *>(ps_json.c_str()),
			                              ps_json.size(), op, ol);
		        },
		    pok);
		if (!pok) {
			throw InvalidInputException("orch_ingest: prune planning failed: " + prune_json);
		}
		auto pdoc = yyjson_ns::yyjson_read(prune_json.c_str(), prune_json.size(), 0);
		if (!pdoc) {
			throw InvalidInputException("orch_ingest: invalid prune JSON");
		}
		YyDocGuard pdoc_guard{pdoc};
		auto proot = yyjson_ns::yyjson_doc_get_root(pdoc);
		string perrs = IngestJoinErrors(yyjson_ns::yyjson_obj_get(proot, "errors"));
		if (!perrs.empty()) {
			throw InvalidInputException("orch_ingest: " + perrs);
		}
		auto stmts = yyjson_ns::yyjson_obj_get(proot, "statements");
		if (stmts && yyjson_ns::yyjson_is_arr(stmts)) {
			size_t si, smax;
			yyjson_ns::yyjson_val *st;
			yyjson_arr_foreach(stmts, si, smax, st) {
				const char *sql = yyjson_ns::yyjson_get_str(st);
				if (!sql) continue;
				string statement(sql);
				if (statement.rfind("DELETE", 0) == 0) {
					result.rows_deleted += IngestExecCount(con, statement, "prune");
				} else {
					IngestExec(con, statement, "prune");
				}
			}
		}
	}

	IngestExec(con, "COMMIT", "transaction commit");

	// Ledger writes land only once the data they describe is durable, so a
	// version can never claim a shape that was rolled back.
	for (auto &lw : ledger) {
		if (lw.new_version) {
			std::ostringstream s;
			s << "INSERT INTO __orch__.ingest_schemas (dataset, version, schema_hash, "
			  << "parent_dataset, columns_json) VALUES (" << SqlEscape(lw.dataset) << ", "
			  << lw.version << ", " << SqlEscape(lw.hash) << ", "
			  << (lw.parent_dataset.empty() ? string("NULL") : SqlEscape(lw.parent_dataset))
			  << ", " << SqlEscape(lw.columns_json) << ")";
			IngestExec(con, s.str(), "ledger version for " + lw.dataset);
		}
		for (auto &c : lw.changes) {
			std::ostringstream s;
			s << "INSERT INTO __orch__.ingest_schema_changes (dataset, version, change_kind, "
			  << "column_name, from_type, to_type, ddl) VALUES (" << SqlEscape(lw.dataset) << ", "
			  << lw.version << ", " << SqlEscape(c[0]) << ", " << SqlEscape(c[1]) << ", "
			  << SqlEscape(c[2]) << ", " << SqlEscape(c[3]) << ", " << SqlEscape(c[4]) << ")";
			IngestExec(con, s.str(), "ledger change for " + lw.dataset);
		}
	}

	DropIngestSourceView(con);
	return result;
}

// ------------------------------------------------------------------------
// Lineage: the loaded tables become Assets, so the sensor, freshness and
// visualization machinery sees them like any other Asset. The source URI is
// recorded as the upstream dataset.
// ------------------------------------------------------------------------
static void RecordIngestLineage(Connection &con, const string &source_uri,
                                 const IngestResult &result, const string &load_id,
                                 const string &source_kind) {
	for (size_t i = 0; i < result.datasets.size(); i++) {
		const string &ds = result.datasets[i];
		std::ostringstream a;
		a << "INSERT OR REPLACE INTO __orch__.assets (name, kind, location, group_name, "
		  << "description, defined_by_task) VALUES (" << SqlEscape(ds) << ", 'table', "
		  << SqlEscape(ds) << ", 'ingest', "
		  << SqlEscape("ingested from " + source_uri) << ", " << SqlEscape("ingest:" + ds) << ")";
		IngestExec(con, a.str(), "asset registration");

		std::ostringstream m;
		m << "INSERT OR REPLACE INTO __orch__.asset_materializations (asset_name, partition_key, "
		  << "materialized_at, run_id, rows, status) VALUES (" << SqlEscape(ds)
		  << ", '__default__', CURRENT_TIMESTAMP, CAST(" << SqlEscape(load_id) << " AS UUID), "
		  << (i == 0 ? result.rows_inserted : 0) << ", 'success')";
		IngestExec(con, m.str(), "materialization record");

		if (!result.parents[i].empty()) {
			std::ostringstream e;
			e << "INSERT OR REPLACE INTO __orch__.asset_edges (upstream_asset, downstream_asset, "
			  << "via_task, edge_type) VALUES (" << SqlEscape(result.parents[i]) << ", "
			  << SqlEscape(ds) << ", " << SqlEscape("ingest:" + result.root_dataset)
			  << ", 'ingest')";
			IngestExec(con, e.str(), "asset edge");
		}
	}

	if (!result.root_dataset.empty()) {
		std::ostringstream l;
		l << "INSERT OR REPLACE INTO __orch__.lineage_edges (src_dataset, dst_dataset, via_task, "
		  << "transform_type, source) VALUES (" << SqlEscape(source_kind + "://" + source_uri)
		  << ", " << SqlEscape(result.root_dataset) << ", "
		  << SqlEscape("ingest:" + result.root_dataset) << ", 'ingest', 'ingest')";
		IngestExec(con, l.str(), "lineage edge");
	}
}

// PRAGMA orch_ingest_preview('path', 'target') — plan only, writes nothing.
static string OrchIngestPreviewPragma(ClientContext &context,
                                       const FunctionParameters &parameters) {
	if (parameters.values.size() < 2) {
		throw InvalidInputException("orch_ingest_preview requires (path, target)");
	}
	string path = parameters.values[0].GetValue<string>();
	string target = parameters.values[1].GetValue<string>();
	int64_t max_nesting = IngestNamedInt(parameters, "max_nesting", kIngestMaxNesting);

	Connection con(*context.db);
	EnsureOrchSchema(con);
	CreateIngestSourceView(con, path);
	string plan_json;
	try {
		plan_json = BuildIngestPlanJson(con, target, "preview", max_nesting);
	} catch (...) {
		DropIngestSourceView(con);
		throw;
	}
	DropIngestSourceView(con);

	auto doc = yyjson_ns::yyjson_read(plan_json.c_str(), plan_json.size(), 0);
	if (!doc) {
		throw InvalidInputException("orch_ingest_preview: invalid plan JSON");
	}
	YyDocGuard doc_guard{doc};
	auto root = yyjson_ns::yyjson_doc_get_root(doc);

	std::ostringstream q;
	q << "SELECT * FROM (VALUES ";
	bool first = true;

	auto tables = yyjson_ns::yyjson_obj_get(root, "tables");
	if (tables && yyjson_ns::yyjson_is_arr(tables)) {
		size_t ti, tmax;
		yyjson_ns::yyjson_val *t;
		yyjson_arr_foreach(tables, ti, tmax, t) {
			string tname = IngestJsonStr(t, "name");
			int64_t depth = IngestJsonInt(t, "depth");
			auto cols = yyjson_ns::yyjson_obj_get(t, "columns");
			if (!cols || !yyjson_ns::yyjson_is_arr(cols)) continue;
			size_t ci, cmax;
			yyjson_ns::yyjson_val *c;
			yyjson_arr_foreach(cols, ci, cmax, c) {
				if (!first) q << ", ";
				first = false;
				q << "(" << SqlEscape(tname) << ", " << depth << "::BIGINT, "
				  << SqlEscape(IngestJsonStr(c, "name")) << ", "
				  << SqlEscape(IngestJsonStr(c, "type")) << ")";
			}
		}
	}

	auto warnings = yyjson_ns::yyjson_obj_get(root, "warnings");
	if (warnings && yyjson_ns::yyjson_is_arr(warnings)) {
		size_t wi, wmax;
		yyjson_ns::yyjson_val *w;
		yyjson_arr_foreach(warnings, wi, wmax, w) {
			const char *msg = yyjson_ns::yyjson_get_str(w);
			if (!msg) continue;
			if (!first) q << ", ";
			first = false;
			q << "('(warning)', -1::BIGINT, '', " << SqlEscape(string(msg)) << ")";
		}
	}

	if (first) {
		return "SELECT NULL::VARCHAR AS table_name, NULL::BIGINT AS depth, "
		       "NULL::VARCHAR AS column_name, NULL::VARCHAR AS column_type WHERE false";
	}
	q << ") AS t(table_name, depth, column_name, column_type)";
	return q.str();
}

// Shared bookkeeping around a load: the row in `ingest_loads` is written
// before the work starts, so a failure still leaves a trace.
static string IngestBegin(Connection &con, const string &source, const string &target,
                           const string &disposition, const string &source_kind) {
	string load_id;
	auto r = con.Query("SELECT uuid()::VARCHAR");
	if (r->HasError() || r->RowCount() == 0) {
		throw InvalidInputException("orch_ingest: cannot generate load id");
	}
	load_id = r->Collection().GetValue(0, 0).ToString();

	std::ostringstream s;
	s << "INSERT INTO __orch__.ingest_loads (load_id, source, dataset, write_disposition, "
	  << "source_kind, tables_written, rows_inserted, rows_deleted, started_at, status) VALUES ("
	  << SqlEscape(load_id) << ", " << SqlEscape(source) << ", " << SqlEscape(target) << ", "
	  << SqlEscape(disposition.empty() ? string("append") : disposition) << ", "
	  << SqlEscape(source_kind) << ", 0, 0, 0, CURRENT_TIMESTAMP, 'running')";
	IngestExec(con, s.str(), "load bookkeeping");
	return load_id;
}

static void IngestMarkFailed(Connection &con, const string &load_id, const string &msg) {
	con.Query("ROLLBACK");
	std::ostringstream s;
	s << "UPDATE __orch__.ingest_loads SET status = 'failed', finished_at = CURRENT_TIMESTAMP, "
	  << "error_message = " << SqlEscape(msg) << " WHERE load_id = " << SqlEscape(load_id);
	con.Query(s.str());
	DropIngestSourceView(con);
}

static void IngestMarkDone(Connection &con, const string &load_id, const IngestResult &result,
                            bool truncated) {
	std::ostringstream s;
	s << "UPDATE __orch__.ingest_loads SET status = 'success', finished_at = CURRENT_TIMESTAMP, "
	  << "tables_written = " << result.tables_written
	  << ", rows_inserted = " << result.rows_inserted
	  << ", rows_deleted = " << result.rows_deleted
	  << ", truncated = " << (truncated ? "true" : "false")
	  << " WHERE load_id = " << SqlEscape(load_id);
	IngestExec(con, s.str(), "load bookkeeping");
}

static string IngestSummarySelect(const string &load_id, const string &target,
                                   const IngestResult &result, bool truncated) {
	std::ostringstream out;
	out << "SELECT " << SqlEscape(load_id) << " AS load_id, " << SqlEscape(target)
	    << " AS dataset, " << result.tables_written << "::BIGINT AS tables_written, "
	    << result.rows_inserted << "::BIGINT AS rows_inserted, " << result.rows_deleted
	    << "::BIGINT AS rows_deleted, " << result.schema_changes << "::BIGINT AS schema_changes, "
	    << (truncated ? "true" : "false") << " AS truncated";
	return out.str();
}

// PRAGMA orch_ingest_run('path', 'target', disposition=..., primary_key=...)
static string OrchIngestRunPragma(ClientContext &context, const FunctionParameters &parameters) {
	if (parameters.values.size() < 2) {
		throw InvalidInputException("orch_ingest_run requires (path, target)");
	}
	string path = parameters.values[0].GetValue<string>();
	string target = parameters.values[1].GetValue<string>();
	string disposition = IngestNamedStr(parameters, "disposition", "append");
	string primary_key = IngestNamedStr(parameters, "primary_key", "");
	int64_t max_nesting = IngestNamedInt(parameters, "max_nesting", kIngestMaxNesting);

	Connection con(*context.db);
	EnsureOrchSchema(con);
	string load_id = IngestBegin(con, path, target, disposition, "file");

	IngestResult result;
	try {
		result = IngestLoadPath(con, path, target, disposition, primary_key, max_nesting, load_id);
		RecordIngestLineage(con, path, result, load_id, "file");
	} catch (std::exception &e) {
		IngestMarkFailed(con, load_id, e.what());
		throw;
	}
	IngestMarkDone(con, load_id, result, false);
	return IngestSummarySelect(load_id, target, result, false);
}

// ------------------------------------------------------------------------
// HTTP source
// ------------------------------------------------------------------------

// Resolve a bearer token from a DuckDB secret. The value never enters the
// task text or the ledger — only the secret's name does.
static string IngestSecretToken(ClientContext &context, const string &secret_name) {
	if (secret_name.empty()) {
		return string();
	}
	auto &manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	auto entry = manager.GetSecretByName(transaction, secret_name);
	if (!entry || !entry->secret) {
		throw InvalidInputException("orch_ingest_http: no secret named '" + secret_name + "'");
	}
	const auto *kv = dynamic_cast<const KeyValueSecret *>(entry->secret.get());
	if (!kv) {
		throw InvalidInputException("orch_ingest_http: secret '" + secret_name +
		                            "' is not a key-value secret");
	}
	static const char *keys[] = {"token", "bearer_token", "key", "api_key", "password"};
	for (auto key : keys) {
		Value v;
		if (kv->TryGetValue(key, v) && !v.IsNull()) {
			string s = v.ToString();
			if (!s.empty()) {
				return s;
			}
		}
	}
	throw InvalidInputException("orch_ingest_http: secret '" + secret_name +
	                            "' has no token/bearer_token/key/api_key/password value");
}

static string IngestTempDir(const string &load_id) {
	const char *base = std::getenv("TMPDIR");
	if (!base || !*base) {
		base = std::getenv("TEMP");
	}
	if (!base || !*base) {
		base = "/tmp";
	}
	string dir(base);
	if (!dir.empty() && dir[dir.size() - 1] != '/' && dir[dir.size() - 1] != '\\') {
		dir += "/";
	}
	return dir + "duckorch_ingest_" + load_id;
}

// PRAGMA orch_ingest_http('url', 'target', secret=..., paginate=..., ...)
static string OrchIngestHttpPragma(ClientContext &context, const FunctionParameters &parameters) {
	if (parameters.values.size() < 2) {
		throw InvalidInputException("orch_ingest_http requires (url, target)");
	}
	string url = parameters.values[0].GetValue<string>();
	string target = parameters.values[1].GetValue<string>();
	string disposition = IngestNamedStr(parameters, "disposition", "append");
	string primary_key = IngestNamedStr(parameters, "primary_key", "");
	int64_t max_nesting = IngestNamedInt(parameters, "max_nesting", kIngestMaxNesting);
	string paginate = IngestNamedStr(parameters, "paginate", "none");
	string records_path = IngestNamedStr(parameters, "records_path", "");
	string cursor_path = IngestNamedStr(parameters, "cursor_path", "");
	string cursor_param = IngestNamedStr(parameters, "cursor_param", "");
	string page_param = IngestNamedStr(parameters, "page_param", "");
	string resource = IngestNamedStr(parameters, "resource", "default");
	string secret_name = IngestNamedStr(parameters, "secret", "");
	string token = IngestNamedStr(parameters, "token", "");
	int64_t max_pages = IngestNamedInt(parameters, "max_pages", 100);

	Connection con(*context.db);
	EnsureOrchSchema(con);
	if (token.empty() && !secret_name.empty()) {
		token = IngestSecretToken(context, secret_name);
	}

	string load_id = IngestBegin(con, url, target, disposition, "http");

	// Resume from wherever the previous run of this resource stopped.
	string cursor_in;
	{
		std::ostringstream s;
		s << "SELECT cursor_value FROM __orch__.ingest_state WHERE source = " << SqlEscape(url)
		  << " AND resource = " << SqlEscape(resource);
		auto r = con.Query(s.str());
		if (!r->HasError() && r->RowCount() > 0 && !r->Collection().GetValue(0, 0).IsNull()) {
			cursor_in = r->Collection().GetValue(0, 0).ToString();
		}
	}

	string out_dir = IngestTempDir(load_id);
	IngestResult result;
	bool truncated = false;
	try {
		std::ostringstream fs;
		fs << "{\"url\":" << JsonEscape(url) << ",\"out_dir\":" << JsonEscape(out_dir)
		   << ",\"paginate\":" << JsonEscape(paginate) << ",\"records_path\":"
		   << JsonEscape(records_path) << ",\"cursor_path\":" << JsonEscape(cursor_path)
		   << ",\"cursor_param\":" << JsonEscape(cursor_param) << ",\"page_param\":"
		   << JsonEscape(page_param) << ",\"cursor_in\":" << JsonEscape(cursor_in)
		   << ",\"max_pages\":" << max_pages << ",\"headers\":[";
		if (!token.empty()) {
			fs << "[\"Authorization\"," << JsonEscape("Bearer " + token) << "]";
		}
		fs << "]}";
		string fs_json = fs.str();

		bool fok = false;
		auto fetch_json = CallRustString(
		    [&](uint8_t **op, size_t *ol) {
			    return orch_ingest_fetch(reinterpret_cast<const uint8_t *>(fs_json.c_str()),
			                              fs_json.size(), op, ol);
		        },
		    fok);
		if (!fok) {
			throw InvalidInputException("orch_ingest_http: fetch failed: " + fetch_json);
		}
		auto fdoc = yyjson_ns::yyjson_read(fetch_json.c_str(), fetch_json.size(), 0);
		if (!fdoc) {
			throw InvalidInputException("orch_ingest_http: invalid fetch JSON");
		}
		YyDocGuard fdoc_guard{fdoc};
		auto froot = yyjson_ns::yyjson_doc_get_root(fdoc);
		int64_t records = IngestJsonInt(froot, "records");
		string cursor_out = IngestJsonStr(froot, "cursor_out");
		truncated = IngestJsonBool(froot, "truncated");

		auto pages = yyjson_ns::yyjson_obj_get(froot, "pages");
		if (pages && yyjson_ns::yyjson_is_arr(pages)) {
			size_t pi, pmax;
			yyjson_ns::yyjson_val *pg;
			yyjson_arr_foreach(pages, pi, pmax, pg) {
				std::ostringstream s;
				s << "INSERT INTO __orch__.ingest_fetches (load_id, page, url, http_status, "
				  << "bytes, records, file_path) VALUES (" << SqlEscape(load_id) << ", "
				  << IngestJsonInt(pg, "page") << ", " << SqlEscape(IngestJsonStr(pg, "url"))
				  << ", " << IngestJsonInt(pg, "status") << ", " << IngestJsonInt(pg, "bytes")
				  << ", " << IngestJsonInt(pg, "records") << ", "
				  << SqlEscape(IngestJsonStr(pg, "file")) << ")";
				IngestExec(con, s.str(), "fetch bookkeeping");
			}
		}

		// An empty fetch is a successful no-op, not a load of nothing: there
		// is no shape to infer, so the tables are left exactly as they are.
		if (records > 0) {
			result = IngestLoadPath(con, out_dir + "/part-*.jsonl", target, disposition,
			                        primary_key, max_nesting, load_id);
			RecordIngestLineage(con, url, result, load_id, "http");
		}

		std::ostringstream st;
		st << "INSERT OR REPLACE INTO __orch__.ingest_state (source, resource, cursor_value, "
		   << "cursor_kind, last_load_id, updated_at) VALUES (" << SqlEscape(url) << ", "
		   << SqlEscape(resource) << ", " << SqlEscape(cursor_out) << ", "
		   << SqlEscape(paginate) << ", " << SqlEscape(load_id) << ", CURRENT_TIMESTAMP)";
		IngestExec(con, st.str(), "cursor state");
	} catch (std::exception &e) {
		IngestMarkFailed(con, load_id, e.what());
		throw;
	}

	IngestMarkDone(con, load_id, result, truncated);
	return IngestSummarySelect(load_id, target, result, truncated);
}

// PRAGMA orch_ingest_state — resume cursors, newest first.
static string OrchIngestStatePragma(ClientContext &context,
                                     const FunctionParameters &parameters) {
	Connection con(*context.db);
	EnsureOrchSchema(con);
	return "SELECT source, resource, cursor_value, cursor_kind, last_load_id, updated_at "
	       "FROM __orch__.ingest_state ORDER BY updated_at DESC";
}

// PRAGMA orch_ingest_reset('source', 'resource') — forget a cursor so the
// next run starts from the beginning.
static void OrchIngestResetPragma(ClientContext &context,
                                   const FunctionParameters &parameters) {
	if (parameters.values.size() < 2) {
		throw InvalidInputException("orch_ingest_reset requires (source, resource)");
	}
	string source = parameters.values[0].GetValue<string>();
	string resource = parameters.values[1].GetValue<string>();
	Connection con(*context.db);
	EnsureOrchSchema(con);
	std::ostringstream s;
	s << "DELETE FROM __orch__.ingest_state WHERE source = " << SqlEscape(source)
	  << " AND resource = " << SqlEscape(resource);
	IngestExec(con, s.str(), "cursor reset");
}

// ========================================================================
// Extension entry
// ========================================================================

static void RegisterDescribedScalarFunction(ExtensionLoader &loader, ScalarFunction function,
                                            vector<string> parameter_names, string description, string example,
                                            string category) {
	auto &signature = function.GetSignature();
	D_ASSERT(signature.GetParameterCount() == parameter_names.size());
	for (idx_t i = 0; i < parameter_names.size(); i++) {
		signature.GetParameter(i).SetName(Identifier(parameter_names[i]));
	}
	CreateScalarFunctionInfo info(std::move(function));
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	FunctionDescription function_description;
	for (const auto &parameter : info.functions.functions[0]->GetSignature().GetParameters()) {
		function_description.parameter_types.push_back(parameter.GetType());
	}
	function_description.parameter_names = std::move(parameter_names);
	function_description.description = std::move(description);
	function_description.examples.push_back(std::move(example));
	function_description.categories.push_back(std::move(category));
	info.descriptions.push_back(std::move(function_description));
	loader.RegisterFunction(std::move(info));
}

static PragmaFunction IngestPragma(const char *name, pragma_query_t query, vector<LogicalType> arguments,
                                  std::initializer_list<pair<const char *, LogicalType>> options) {
	FunctionSignature signature(std::move(arguments), LogicalType::INVALID);
	TypedKwargs kwargs;
	for (const auto &option : options) {
		kwargs.Add(option.first, option.second);
	}
	signature.AddTypedKwargs("options", std::move(kwargs));
	return PragmaFunction::PragmaCall(name, query, std::move(signature));
}

static void RegisterFeatureMacros(ExtensionLoader &loader) {
	Connection connection(loader.GetDatabaseInstance());
	for (auto &statement : connection.ExtractStatements(DUCKORCH_FEATURE_SQL)) {
		auto &info = statement->Cast<CreateStatement>().info->Cast<CreateMacroInfo>();
		info.internal = true;
		info.temporary = true;
		loader.RegisterFunction(info);
	}
}

static void LoadInternal(ExtensionLoader &loader) {
	RegisterFeatureMacros(loader);
	auto &config = loader.GetDatabaseInstance().config;
	config.AddExtensionOption("orch_openlineage_url",
	                          "OpenLineage backend URL (e.g. http://localhost:5000/api/v1/lineage)",
	                          LogicalType::VARCHAR, Value(""), SetOlUrl);
	config.AddExtensionOption("orch_openlineage_api_key", "OpenLineage API key",
	                          LogicalType::VARCHAR, Value(""), SetOlApiKey);
	config.AddExtensionOption("orch_openlineage_debug", "Log OpenLineage events to stderr",
	                          LogicalType::BOOLEAN, Value(false), SetOlDebug);
	config.AddExtensionOption("orch_namespace", "Job namespace for OpenLineage events",
	                          LogicalType::VARCHAR, Value("duckdb"), SetOrchNamespace);
	config.AddExtensionOption("orch_max_parallel",
	                          "Maximum parallel tasks per DAG layer",
	                          LogicalType::BIGINT, Value::BIGINT(1), SetOrchMaxParallel);
	config.AddExtensionOption(
	    "orch_capture_interactive",
	    "Capture column lineage for ad-hoc INSERT/CTAS queries via ParserExtension",
	    LogicalType::BOOLEAN, Value(false), SetOrchCaptureInteractive);

	// OptimizerExtension hook for ad-hoc query column lineage capture.
	g_db_for_capture = &loader.GetDatabaseInstance();
	OptimizerExtension oext;
	oext.pre_optimize_function = OrchPreOptimize;
	OptimizerExtension::Register(config, std::move(oext));

	RegisterDescribedScalarFunction(
	    loader, ScalarFunction("orch_hello", {LogicalType::VARCHAR}, LogicalType::VARCHAR, OrchHelloFunc), {"name"},
	    "Returns a greeting from the duckorch core library for the supplied name.", "orch_hello('world')", "greeting");
	RegisterDescribedScalarFunction(
	    loader, ScalarFunction("orch_extract_io", {LogicalType::VARCHAR}, LogicalType::VARCHAR, OrchExtractIoFunc),
	    {"sql"}, "Extracts input and output datasets from a SQL statement as JSON.",
	    "orch_extract_io('INSERT INTO dst SELECT * FROM src')", "lineage");
	RegisterDescribedScalarFunction(loader,
	                                ScalarFunction("orch_parse_task", {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                               LogicalType::VARCHAR, OrchParseTaskFunc),
	                                {"sql", "file_path"},
	                                "Parses a task SQL document and returns its task metadata as JSON.",
	                                "orch_parse_task('-- @task name=demo' || chr(10) || 'SELECT 1', 'demo.sql')", "tasks");
	RegisterDescribedScalarFunction(
	    loader,
	    ScalarFunction("orch_load_directory_json", {LogicalType::VARCHAR}, LogicalType::VARCHAR, OrchLoadDirectoryFunc),
	    {"path"}, "Walks a directory's SQL files and returns parsed tasks and errors as JSON.",
	    "orch_load_directory_json('.')", "tasks");
	RegisterDescribedScalarFunction(
	    loader, ScalarFunction("orch_build_dag", {LogicalType::VARCHAR}, LogicalType::VARCHAR, OrchBuildDagFunc),
	    {"tasks_json"}, "Builds a dependency DAG from task definitions encoded as JSON.", "orch_build_dag('[]')",
	    "dag");
	RegisterDescribedScalarFunction(
	    loader,
	    ScalarFunction("orch_render_mermaid", {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::VARCHAR},
		               LogicalType::VARCHAR, OrchRenderMermaidFunc),
	    {"dag_json", "mode", "statuses_json"},
	    "Renders a task DAG and lineage as Mermaid text using execution statuses.",
	    "orch_render_mermaid('{\"order\":[],\"task_edges\":[],\"lineage_edges\":[]}', 0, '[]')", "visualization");
	RegisterDescribedScalarFunction(
	    loader,
	    ScalarFunction("orch_downstream_of", {LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::VARCHAR,
		               OrchDownstreamOfFunc),
	    {"tasks_json", "failed_task"},
	    "Returns the task names downstream of a failed task from task definitions encoded as JSON.",
	    "orch_downstream_of('[]', 'failed_task')", "dag");

	// PRAGMAs: side-effect ones use pragma_function_t (void return).
	// orch_visualize stays pragma_query_t since it returns a SELECT statement.
	// DuckDB 1.5.x exposes no ExtensionLoader::RegisterFunction(CreatePragmaFunctionInfo)
	// overload, so pragma descriptions cannot be attached through the extension API.
	loader.RegisterFunction(PragmaFunction::PragmaStatement(
	    "orch_init", static_cast<pragma_function_t>(OrchInitPragma)));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_register", static_cast<pragma_function_t>(OrchRegisterPragma),
	    {LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaStatement(
	    "orch_run", static_cast<pragma_function_t>(OrchRunPragma)));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_visualize", OrchVisualizePragma, {LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaStatement(
	    "orch_test", static_cast<pragma_function_t>(OrchTestPragma)));

	// Phase 13 m2: Asset read-side pragmas. All `pragma_query_t` — they
	// return a SELECT statement so duckdb prints rows natively.
	loader.RegisterFunction(PragmaFunction::PragmaStatement(
	    "orch_asset_list", OrchAssetListPragma));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_asset_list_group", OrchAssetListGroupPragma, {LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_asset_show", OrchAssetShowPragma, {LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_asset_materializations", OrchAssetMaterializationsPragma,
	    {LogicalType::VARCHAR, LogicalType::BIGINT}));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_asset_lineage", OrchAssetLineagePragma, {LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaStatement(
	    "orch_asset_health", OrchAssetHealthPragma));

	// Phase 16: Asset Check execution + history.
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_check_run", OrchCheckRunPragma, {LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_check_history", OrchCheckHistoryPragma,
	    {LogicalType::VARCHAR, LogicalType::BIGINT}));

	// Phase 14: Partition + backfill pragmas.
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_asset_partitions", OrchAssetPartitionsPragma, {LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_asset_partitions_calendar", OrchAssetPartitionsCalendarPragma,
	    {LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_backfill", static_cast<pragma_function_t>(OrchBackfillPragma),
	    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_backfill_missing",
	    static_cast<pragma_function_t>(OrchBackfillMissingPragma),
	    {LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_run_partition", static_cast<pragma_function_t>(OrchRunPartitionPragma),
	    {LogicalType::VARCHAR, LogicalType::VARCHAR}));

	// Phase 15: AutomationCondition + sensor pragmas.
	loader.RegisterFunction(PragmaFunction::PragmaStatement(
	    "orch_automation_status", OrchAutomationStatusPragma));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_automation_simulate", OrchAutomationSimulatePragma,
	    {LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaStatement(
	    "orch_sensor_start", static_cast<pragma_function_t>(OrchSensorStartPragma)));
	loader.RegisterFunction(PragmaFunction::PragmaStatement(
	    "orch_sensor_stop", static_cast<pragma_function_t>(OrchSensorStopPragma)));
	loader.RegisterFunction(PragmaFunction::PragmaStatement(
	    "orch_sensor_status", OrchSensorStatusPragma));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_sensor_set_interval",
	    static_cast<pragma_function_t>(OrchSensorSetIntervalPragma),
	    {LogicalType::BIGINT}));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_restate", static_cast<pragma_function_t>(OrchRestatePragma),
	    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}));

	// Phase 17: Dynamic Asset surface (Snowflake compat).
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_create_dynamic_asset", OrchCreateDynamicAssetPragma,
	    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}));
	loader.RegisterFunction(PragmaFunction::PragmaStatement(
	    "orch_dynamic_list", OrchDynamicListPragma));
	loader.RegisterFunction(PragmaFunction::PragmaCall(
	    "orch_dynamic_refresh",
	    static_cast<pragma_function_t>(OrchDynamicRefreshPragma),
	    {LogicalType::VARCHAR}));

	// Phase 19: JSON ingestion. preview/run/http/state are `pragma_query_t`
	// (they return rows); reset is a side-effect pragma.
	{
		loader.RegisterFunction(IngestPragma("orch_ingest_preview", OrchIngestPreviewPragma,
		                                    {LogicalType::VARCHAR, LogicalType::VARCHAR},
		                                    {{"max_nesting", LogicalType::BIGINT}}));
		loader.RegisterFunction(IngestPragma("orch_ingest_run", OrchIngestRunPragma,
		                                    {LogicalType::VARCHAR, LogicalType::VARCHAR},
		                                    {{"disposition", LogicalType::VARCHAR},
		                                     {"primary_key", LogicalType::VARCHAR},
		                                     {"max_nesting", LogicalType::BIGINT}}));
		loader.RegisterFunction(IngestPragma("orch_ingest_http", OrchIngestHttpPragma,
		                                    {LogicalType::VARCHAR, LogicalType::VARCHAR},
		                                    {{"disposition", LogicalType::VARCHAR},
		                                     {"primary_key", LogicalType::VARCHAR},
		                                     {"max_nesting", LogicalType::BIGINT},
		                                     {"paginate", LogicalType::VARCHAR},
		                                     {"records_path", LogicalType::VARCHAR},
		                                     {"cursor_path", LogicalType::VARCHAR},
		                                     {"cursor_param", LogicalType::VARCHAR},
		                                     {"page_param", LogicalType::VARCHAR},
		                                     {"resource", LogicalType::VARCHAR},
		                                     {"secret", LogicalType::VARCHAR},
		                                     {"token", LogicalType::VARCHAR},
		                                     {"max_pages", LogicalType::BIGINT}}));

		loader.RegisterFunction(PragmaFunction::PragmaStatement(
		    "orch_ingest_state", OrchIngestStatePragma));
		loader.RegisterFunction(PragmaFunction::PragmaCall(
		    "orch_ingest_reset", static_cast<pragma_function_t>(OrchIngestResetPragma),
		    {LogicalType::VARCHAR, LogicalType::VARCHAR}));
	}
}

void DuckorchExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string DuckorchExtension::Name() {
	return "duckorch";
}

std::string DuckorchExtension::Version() const {
#ifdef EXT_VERSION_DUCKORCH
	return EXT_VERSION_DUCKORCH;
#else
	return "0.4.0";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(duckorch, loader) {
	duckdb::LoadInternal(loader);
}
}
