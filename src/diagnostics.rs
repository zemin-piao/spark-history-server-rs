//! Troubleshooting diagnostics built from the raw Spark listener events stored in DuckDB.
//!
//! Everything here is derived from real event data: job/stage/task outcomes, task metrics
//! (GC, spill, shuffle, skew) and executor lifecycle events. The output is shaped for the
//! web UI: every application gets a health verdict plus a ranked list of findings, each with
//! the evidence that triggered it and a concrete suggestion for what to change.

use std::collections::HashMap;

use anyhow::Result;
use serde::Serialize;
use serde_json::Value;

use crate::storage::HistoryProvider;

// ============================================================================
// Public data model
// ============================================================================

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Critical,
    Warning,
    Info,
}

impl Severity {
    pub fn css(&self) -> &'static str {
        match self {
            Severity::Critical => "critical",
            Severity::Warning => "warning",
            Severity::Info => "info",
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Severity::Critical => "Critical",
            Severity::Warning => "Warning",
            Severity::Info => "Info",
        }
    }
}

/// A single detected problem, with evidence and a suggested fix
#[derive(Debug, Clone, Serialize)]
pub struct Finding {
    pub severity: Severity,
    pub category: String,
    pub title: String,
    /// What we observed, in numbers
    pub evidence: String,
    /// Why this matters / what is likely going on
    pub explanation: String,
    /// What to try next
    pub recommendation: String,
    pub app_id: String,
    pub app_name: String,
    pub stage_id: Option<i64>,
}

impl Finding {
    pub fn severity_css(&self) -> &'static str {
        self.severity.css()
    }
    pub fn severity_label(&self) -> &'static str {
        self.severity.label()
    }
    /// In-page link target on the application page
    pub fn anchor(&self) -> String {
        match self.stage_id {
            Some(id) => format!("#stage-{}", id),
            None => "#diagnosis".to_string(),
        }
    }
    pub fn stage_label(&self) -> String {
        self.stage_id
            .map(|s| format!("Stage {}", s))
            .unwrap_or_default()
    }
}

/// One row of the applications table
#[derive(Debug, Clone, Serialize)]
pub struct AppSummary {
    pub app_id: String,
    pub app_name: String,
    pub spark_app_id: String,
    pub user: String,
    pub spark_version: String,
    pub start_ms: i64,
    pub end_ms: Option<i64>,
    pub duration_ms: i64,
    /// "Succeeded", "Failed" or "Incomplete"
    pub status: String,
    pub jobs_total: i64,
    pub jobs_failed: i64,
    pub stages_total: i64,
    pub stages_failed: i64,
    pub tasks_total: i64,
    pub tasks_failed: i64,
    pub executors_added: i64,
    pub executors_lost: i64,
    pub gc_pct: f64,
    pub spill_bytes: f64,
    pub shuffle_read_bytes: f64,
    pub shuffle_write_bytes: f64,
    pub input_bytes: f64,
    /// "critical", "warning" or "ok"
    pub health: String,
    pub critical_count: usize,
    pub warning_count: usize,
    pub top_issue: String,
    // Pre-formatted values for display
    pub start_display: String,
    pub duration_display: String,
    pub spill_display: String,
    pub shuffle_display: String,
    pub input_display: String,
    pub gc_display: String,
}

impl AppSummary {
    pub fn status_css(&self) -> &'static str {
        match self.status.as_str() {
            "Failed" => "critical",
            "Incomplete" => "warning",
            _ => "ok",
        }
    }
    pub fn health_label(&self) -> &'static str {
        match self.health.as_str() {
            "critical" => "Critical",
            "warning" => "Warning",
            _ => "Healthy",
        }
    }
    pub fn health_rank(&self) -> u8 {
        match self.health.as_str() {
            "critical" => 0,
            "warning" => 1,
            _ => 2,
        }
    }
}

/// Per-stage metrics, used for the bottleneck table and timeline
#[derive(Debug, Clone, Serialize)]
pub struct StageDiag {
    pub stage_id: i64,
    pub attempt: i64,
    pub name: String,
    /// "Completed", "Failed" or "Running/Unknown"
    pub status: String,
    pub failure_reason: String,
    pub num_tasks: i64,
    pub tasks_run: i64,
    pub tasks_failed: i64,
    pub tasks_killed: i64,
    pub submit_ms: Option<i64>,
    pub complete_ms: Option<i64>,
    pub duration_ms: i64,
    pub task_median_ms: f64,
    pub task_p95_ms: f64,
    pub task_max_ms: f64,
    /// max / median task run time
    pub skew_ratio: f64,
    pub total_run_ms: f64,
    pub gc_ms: f64,
    pub gc_pct: f64,
    pub spill_memory_bytes: f64,
    pub spill_disk_bytes: f64,
    pub shuffle_read_bytes: f64,
    pub shuffle_write_bytes: f64,
    pub fetch_wait_ms: f64,
    pub input_bytes: f64,
    pub output_bytes: f64,
    pub peak_exec_memory_bytes: f64,
    /// Share of the application's wall-clock time this stage was running (0-100)
    pub share_of_app_pct: f64,
    // Timeline position (percent of app duration)
    pub timeline_left_pct: f64,
    pub timeline_width_pct: f64,
    /// Worst severity of findings attached to this stage ("critical", "warning", "info", "")
    pub flag: String,
    pub flags: Vec<String>,
    // Display values
    pub duration_display: String,
    pub median_display: String,
    pub max_display: String,
    pub spill_display: String,
    pub shuffle_read_display: String,
    pub shuffle_write_display: String,
    pub input_display: String,
    pub gc_display: String,
    pub skew_display: String,
}

impl StageDiag {
    pub fn status_css(&self) -> &'static str {
        match self.status.as_str() {
            "Failed" => "critical",
            "Completed" => "ok",
            _ => "warning",
        }
    }
    pub fn short_name(&self) -> String {
        truncate(&self.name, 60)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct JobDiag {
    pub job_id: i64,
    pub result: String,
    pub error: String,
    pub stage_ids: String,
    pub submit_ms: Option<i64>,
    pub complete_ms: Option<i64>,
    pub duration_display: String,
}

impl JobDiag {
    pub fn failed(&self) -> bool {
        !self.result.is_empty() && self.result != "JobSucceeded"
    }
    pub fn error_headline(&self) -> String {
        first_line(&self.error, 220)
    }
}

/// Failed tasks grouped by root cause
#[derive(Debug, Clone, Serialize)]
pub struct TaskFailureGroup {
    pub reason: String,
    pub error_class: String,
    pub message: String,
    pub count: i64,
    pub stages: String,
    pub executors: String,
    pub stack_trace: String,
    pub hint: String,
}

impl TaskFailureGroup {
    pub fn headline(&self) -> String {
        let msg = first_line(&self.message, 200);
        match (self.error_class.is_empty(), msg.is_empty()) {
            (false, false) => format!("{}: {}", short_class(&self.error_class), msg),
            (false, true) => short_class(&self.error_class),
            (true, false) => msg,
            (true, true) => self.reason.clone(),
        }
    }
    pub fn reason_css(&self) -> &'static str {
        match self.reason.as_str() {
            "TaskKilled" => "info",
            "ExecutorLostFailure" | "FetchFailed" | "ExceptionFailure" => "critical",
            _ => "warning",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ExecutorDiag {
    pub executor_id: String,
    pub host: String,
    pub cores: i64,
    pub added_ms: Option<i64>,
    pub removed_ms: Option<i64>,
    pub removed_reason: String,
    pub tasks: i64,
    pub failed_tasks: i64,
    pub run_ms: f64,
    pub gc_ms: f64,
    pub gc_display: String,
    pub run_display: String,
    pub lost: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConfigEntry {
    pub key: String,
    pub value: String,
}

/// Everything shown on the per-application troubleshooting page
#[derive(Debug, Clone, Serialize)]
pub struct AppDetail {
    pub summary: AppSummary,
    pub findings: Vec<Finding>,
    pub stages: Vec<StageDiag>,
    pub jobs: Vec<JobDiag>,
    pub task_failures: Vec<TaskFailureGroup>,
    pub executors: Vec<ExecutorDiag>,
    pub config: Vec<ConfigEntry>,
}

/// Fleet-wide view for the overview page
#[derive(Debug, Clone, Serialize)]
pub struct Overview {
    pub apps: Vec<AppSummary>,
    pub findings: Vec<Finding>,
    pub failure_reasons: Vec<FailureReasonRollup>,
    pub total_apps: usize,
    pub failed_apps: usize,
    pub incomplete_apps: usize,
    pub apps_with_issues: usize,
    pub healthy_apps: usize,
    pub total_failed_tasks: i64,
    pub total_tasks: i64,
    pub total_spill_display: String,
    pub critical_findings: usize,
    pub warning_findings: usize,
}

/// Failure reasons aggregated across all applications
#[derive(Debug, Clone, Serialize)]
pub struct FailureReasonRollup {
    pub headline: String,
    pub reason: String,
    pub count: i64,
    pub apps: usize,
    pub hint: String,
}

// ============================================================================
// Thresholds
// ============================================================================

const GC_WARN_PCT: f64 = 10.0;
const GC_CRIT_PCT: f64 = 25.0;
/// Ignore GC ratios computed on tiny amounts of work
const GC_MIN_RUN_MS: f64 = 10_000.0;
const SKEW_WARN_RATIO: f64 = 3.0;
const SKEW_CRIT_RATIO: f64 = 10.0;
/// A straggler must be at least this much slower than the median to matter
const SKEW_MIN_GAP_MS: f64 = 5_000.0;
const SKEW_MIN_TASKS: i64 = 4;
const SPILL_CRIT_BYTES: f64 = 10.0 * GB;
const FETCH_WAIT_WARN_PCT: f64 = 20.0;
const BOTTLENECK_SHARE_PCT: f64 = 40.0;
const BOTTLENECK_MIN_MS: i64 = 30_000;

const KB: f64 = 1024.0;
const MB: f64 = 1024.0 * KB;
const GB: f64 = 1024.0 * MB;

/// Spark properties worth showing next to findings
const INTERESTING_CONFIG: &[&str] = &[
    "spark.executor.memory",
    "spark.executor.memoryOverhead",
    "spark.executor.cores",
    "spark.executor.instances",
    "spark.driver.memory",
    "spark.dynamicAllocation.enabled",
    "spark.dynamicAllocation.maxExecutors",
    "spark.sql.shuffle.partitions",
    "spark.default.parallelism",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.memory.fraction",
    "spark.speculation",
    "spark.master",
];

// ============================================================================
// Entry points
// ============================================================================

/// Build the fleet overview (all applications, all findings)
pub async fn overview(provider: &HistoryProvider) -> Result<Overview> {
    let data = RawData::load(provider, None).await?;
    let mut apps = Vec::new();
    let mut findings = Vec::new();
    let mut rollup: HashMap<(String, String), (i64, std::collections::HashSet<String>, String)> =
        HashMap::new();

    for app_id in data.app_ids() {
        let detail = data.build_app(&app_id);
        for f in &detail.task_failures {
            let key = (f.reason.clone(), f.headline());
            let entry = rollup
                .entry(key)
                .or_insert_with(|| (0, Default::default(), f.hint.clone()));
            entry.0 += f.count;
            entry.1.insert(app_id.clone());
        }
        findings.extend(detail.findings);
        apps.push(detail.summary);
    }

    apps.sort_by(|a, b| {
        a.health_rank()
            .cmp(&b.health_rank())
            .then(b.start_ms.cmp(&a.start_ms))
    });
    findings.sort_by_key(|f| f.severity);

    let mut failure_reasons: Vec<FailureReasonRollup> = rollup
        .into_iter()
        .map(
            |((reason, headline), (count, apps, hint))| FailureReasonRollup {
                headline,
                reason,
                count,
                apps: apps.len(),
                hint,
            },
        )
        .collect();
    failure_reasons.sort_by_key(|r| std::cmp::Reverse(r.count));
    failure_reasons.truncate(10);

    let total_spill: f64 = apps.iter().map(|a| a.spill_bytes).sum();
    Ok(Overview {
        total_apps: apps.len(),
        failed_apps: apps.iter().filter(|a| a.status == "Failed").count(),
        incomplete_apps: apps.iter().filter(|a| a.status == "Incomplete").count(),
        apps_with_issues: apps.iter().filter(|a| a.health != "ok").count(),
        healthy_apps: apps.iter().filter(|a| a.health == "ok").count(),
        total_failed_tasks: apps.iter().map(|a| a.tasks_failed).sum(),
        total_tasks: apps.iter().map(|a| a.tasks_total).sum(),
        total_spill_display: fmt_bytes(total_spill),
        critical_findings: findings
            .iter()
            .filter(|f| f.severity == Severity::Critical)
            .count(),
        warning_findings: findings
            .iter()
            .filter(|f| f.severity == Severity::Warning)
            .count(),
        apps,
        findings,
        failure_reasons,
    })
}

/// Build the detailed troubleshooting view for one application
pub async fn app_detail(provider: &HistoryProvider, app_id: &str) -> Result<Option<AppDetail>> {
    let data = RawData::load(provider, Some(app_id)).await?;
    if !data.app_ids().iter().any(|a| a == app_id) {
        return Ok(None);
    }
    Ok(Some(data.build_app(app_id)))
}

// ============================================================================
// Raw data loading
// ============================================================================

#[derive(Default)]
struct RawData {
    apps: Vec<Value>,
    stages: Vec<Value>,
    task_stats: Vec<Value>,
    task_failures: Vec<Value>,
    jobs: Vec<Value>,
    executors: Vec<Value>,
    executor_tasks: Vec<Value>,
    config: Vec<Value>,
}

/// `json_extract_string(raw_data, '$."A"."B"')`
fn j(path: &[&str]) -> String {
    let p: Vec<String> = path.iter().map(|k| format!("\"{}\"", k)).collect();
    format!("json_extract_string(raw_data, '$.{}')", p.join("."))
}

fn jnum(path: &[&str]) -> String {
    format!("TRY_CAST({} AS DOUBLE)", j(path))
}

fn jint(path: &[&str]) -> String {
    format!("TRY_CAST({} AS BIGINT)", j(path))
}

fn sql_escape(s: &str) -> String {
    s.replace('\'', "''")
}

impl RawData {
    async fn load(provider: &HistoryProvider, app_id: Option<&str>) -> Result<Self> {
        let app_filter = app_id
            .map(|a| format!("AND app_id = '{}'", sql_escape(a)))
            .unwrap_or_default();
        let w = &app_filter;

        let apps_sql = format!(
            "SELECT app_id,
                max(CASE WHEN event_type = 'SparkListenerApplicationStart' THEN {name} END) AS app_name,
                max(CASE WHEN event_type = 'SparkListenerApplicationStart' THEN {sid} END) AS spark_app_id,
                max(CASE WHEN event_type = 'SparkListenerApplicationStart' THEN {user} END) AS app_user,
                max(CASE WHEN event_type = 'SparkListenerLogStart' THEN {ver} END) AS spark_version,
                min(CASE WHEN event_type = 'SparkListenerApplicationStart' THEN {ts} END) AS start_ms,
                max(CASE WHEN event_type = 'SparkListenerApplicationEnd' THEN {ts} END) AS end_ms,
                max(CASE WHEN event_type = 'SparkListenerTaskEnd' THEN {finish} END) AS last_task_ms,
                min(CASE WHEN event_type = 'SparkListenerJobStart' THEN {jsub} END) AS first_job_ms
             FROM events WHERE 1=1 {w} GROUP BY app_id",
            name = j(&["App Name"]),
            sid = j(&["App ID"]),
            user = j(&["User"]),
            ver = j(&["Spark Version"]),
            ts = jint(&["Timestamp"]),
            finish = jint(&["Task Info", "Finish Time"]),
            jsub = jint(&["Submission Time"]),
        );

        let stages_sql = format!(
            "SELECT app_id, event_type,
                {sid} AS stage_id, {att} AS attempt, {name} AS name, {n} AS num_tasks,
                {sub} AS submit_ms, {comp} AS complete_ms, {fail} AS failure_reason
             FROM events
             WHERE event_type IN ('SparkListenerStageSubmitted', 'SparkListenerStageCompleted') {w}",
            sid = jint(&["Stage Info", "Stage ID"]),
            att = jint(&["Stage Info", "Stage Attempt ID"]),
            name = j(&["Stage Info", "Stage Name"]),
            n = jint(&["Stage Info", "Number of Tasks"]),
            sub = jint(&["Stage Info", "Submission Time"]),
            comp = jint(&["Stage Info", "Completion Time"]),
            fail = j(&["Stage Info", "Failure Reason"]),
        );

        let task_cte = format!(
            "WITH t AS (
                SELECT app_id, stage_id,
                    coalesce({att}, 0) AS attempt,
                    {reason} AS reason,
                    {exec} AS executor_id,
                    coalesce({run}, 0) AS run_ms,
                    coalesce({gc}, 0) AS gc_ms,
                    coalesce({mspill}, 0) AS mspill,
                    coalesce({dspill}, 0) AS dspill,
                    coalesce({rrem}, 0) + coalesce({rloc}, 0) AS shuffle_read,
                    coalesce({fwait}, 0) AS fetch_wait,
                    coalesce({swrite}, 0) AS shuffle_write,
                    coalesce({input}, 0) AS input_bytes,
                    coalesce({output}, 0) AS output_bytes,
                    coalesce({peak}, 0) AS peak_mem
                FROM events WHERE event_type = 'SparkListenerTaskEnd' {w}
            )",
            att = jint(&["Stage Attempt ID"]),
            reason = j(&["Task End Reason", "Reason"]),
            exec = j(&["Task Info", "Executor ID"]),
            run = jnum(&["Task Metrics", "Executor Run Time"]),
            gc = jnum(&["Task Metrics", "JVM GC Time"]),
            mspill = jnum(&["Task Metrics", "Memory Bytes Spilled"]),
            dspill = jnum(&["Task Metrics", "Disk Bytes Spilled"]),
            rrem = jnum(&["Task Metrics", "Shuffle Read Metrics", "Remote Bytes Read"]),
            rloc = jnum(&["Task Metrics", "Shuffle Read Metrics", "Local Bytes Read"]),
            fwait = jnum(&["Task Metrics", "Shuffle Read Metrics", "Fetch Wait Time"]),
            swrite = jnum(&[
                "Task Metrics",
                "Shuffle Write Metrics",
                "Shuffle Bytes Written"
            ]),
            input = jnum(&["Task Metrics", "Input Metrics", "Bytes Read"]),
            output = jnum(&["Task Metrics", "Output Metrics", "Bytes Written"]),
            peak = jnum(&["Task Metrics", "Peak Execution Memory"]),
        );

        let task_stats_sql = format!(
            "{task_cte}
             SELECT app_id, stage_id, attempt,
                count(*) AS tasks,
                count(*) FILTER (WHERE reason IS NOT NULL AND reason <> 'Success' AND reason <> 'TaskKilled') AS failed,
                count(*) FILTER (WHERE reason = 'TaskKilled') AS killed,
                coalesce(quantile_cont(run_ms, 0.5) FILTER (WHERE reason = 'Success' OR reason IS NULL), 0) AS median_ms,
                coalesce(quantile_cont(run_ms, 0.95) FILTER (WHERE reason = 'Success' OR reason IS NULL), 0) AS p95_ms,
                coalesce(max(run_ms) FILTER (WHERE reason = 'Success' OR reason IS NULL), 0) AS max_ms,
                sum(run_ms) AS run_ms, sum(gc_ms) AS gc_ms,
                sum(mspill) AS mspill, sum(dspill) AS dspill,
                sum(shuffle_read) AS shuffle_read, sum(fetch_wait) AS fetch_wait,
                sum(shuffle_write) AS shuffle_write,
                sum(input_bytes) AS input_bytes, sum(output_bytes) AS output_bytes,
                max(peak_mem) AS peak_mem
             FROM t GROUP BY app_id, stage_id, attempt"
        );

        let executor_tasks_sql = format!(
            "{task_cte}
             SELECT app_id, executor_id, count(*) AS tasks,
                count(*) FILTER (WHERE reason IS NOT NULL AND reason <> 'Success' AND reason <> 'TaskKilled') AS failed,
                sum(run_ms) AS run_ms, sum(gc_ms) AS gc_ms
             FROM t GROUP BY app_id, executor_id"
        );

        let failures_sql = format!(
            "SELECT app_id, reason, error_class, message,
                count(*) AS n,
                string_agg(DISTINCT CAST(stage_id AS VARCHAR), ', ') AS stages,
                string_agg(DISTINCT executor_id, ', ') AS executors,
                any_value(stack) AS stack
             FROM (
                SELECT app_id, stage_id,
                    {reason} AS reason,
                    coalesce({class}, '') AS error_class,
                    substr(coalesce({desc}, {loss}, {kill}, {msg}, ''), 1, 500) AS message,
                    {exec} AS executor_id,
                    substr(coalesce({stack}, ''), 1, 4000) AS stack
                FROM events WHERE event_type = 'SparkListenerTaskEnd' {w}
             ) WHERE reason IS NOT NULL AND reason <> 'Success'
             GROUP BY app_id, reason, error_class, message
             ORDER BY n DESC",
            reason = j(&["Task End Reason", "Reason"]),
            class = j(&["Task End Reason", "Class Name"]),
            desc = j(&["Task End Reason", "Description"]),
            loss = j(&["Task End Reason", "Loss Reason"]),
            kill = j(&["Task End Reason", "Kill Reason"]),
            msg = j(&["Task End Reason", "Message"]),
            exec = j(&["Task Info", "Executor ID"]),
            stack = j(&["Task End Reason", "Full Stack Trace"]),
        );

        let jobs_sql = format!(
            "SELECT app_id, event_type, job_id,
                {res} AS result, {exc} AS error,
                {sub} AS submit_ms, {comp} AS complete_ms,
                {stages} AS stage_ids
             FROM events WHERE event_type IN ('SparkListenerJobStart', 'SparkListenerJobEnd') {w}",
            res = j(&["Job Result", "Result"]),
            exc = j(&["Job Result", "Exception", "Message"]),
            sub = jint(&["Submission Time"]),
            comp = jint(&["Completion Time"]),
            stages = j(&["Stage IDs"]),
        );

        let executors_sql = format!(
            "SELECT app_id, event_type, {id} AS executor_id, {ts} AS ts,
                {host} AS host, {cores} AS cores, {reason} AS removed_reason
             FROM events
             WHERE event_type IN ('SparkListenerExecutorAdded', 'SparkListenerExecutorRemoved') {w}",
            id = j(&["Executor ID"]),
            ts = jint(&["Timestamp"]),
            host = j(&["Executor Info", "Host"]),
            cores = jint(&["Executor Info", "Total Cores"]),
            reason = j(&["Removed Reason"]),
        );

        let config_cols: Vec<String> = INTERESTING_CONFIG
            .iter()
            .enumerate()
            .map(|(i, k)| format!("{} AS c{}", j(&["Spark Properties", k]), i))
            .collect();
        let config_sql = format!(
            "SELECT app_id, {} FROM events WHERE event_type = 'SparkListenerEnvironmentUpdate' {w}",
            config_cols.join(", ")
        );

        let q = |sql: String| async move { provider.execute_custom_query(&sql).await };
        let (apps, stages, task_stats, task_failures, jobs, executors, executor_tasks, config) = tokio::try_join!(
            q(apps_sql),
            q(stages_sql),
            q(task_stats_sql),
            q(failures_sql),
            q(jobs_sql),
            q(executors_sql),
            q(executor_tasks_sql),
            q(config_sql),
        )?;

        Ok(Self {
            apps,
            stages,
            task_stats,
            task_failures,
            jobs,
            executors,
            executor_tasks,
            config,
        })
    }

    fn app_ids(&self) -> Vec<String> {
        self.apps.iter().map(|r| s(r, "app_id")).collect()
    }

    fn build_app(&self, app_id: &str) -> AppDetail {
        let for_app = |rows: &'_ [Value]| -> Vec<Value> {
            rows.iter()
                .filter(|r| r.get("app_id").and_then(|v| v.as_str()) == Some(app_id))
                .cloned()
                .collect()
        };
        let app_row = self
            .apps
            .iter()
            .find(|r| s(r, "app_id") == app_id)
            .cloned()
            .unwrap_or(Value::Null);

        let jobs = build_jobs(&for_app(&self.jobs));
        let mut stages = build_stages(&for_app(&self.stages), &for_app(&self.task_stats));
        let task_failures = build_failures(&for_app(&self.task_failures));
        let executors = build_executors(&for_app(&self.executors), &for_app(&self.executor_tasks));
        let config = build_config(&for_app(&self.config));

        // ---- application timing & status ----
        let end_ms = i_opt(&app_row, "end_ms");
        let start_ms = i_opt(&app_row, "start_ms")
            .or_else(|| i_opt(&app_row, "first_job_ms"))
            .or_else(|| stages.iter().filter_map(|s| s.submit_ms).min())
            .unwrap_or(0);
        let last_seen = end_ms
            .or_else(|| i_opt(&app_row, "last_task_ms"))
            .or_else(|| stages.iter().filter_map(|s| s.complete_ms).max())
            .unwrap_or(start_ms);
        let duration_ms = (last_seen - start_ms).max(0);

        let jobs_failed = jobs.iter().filter(|j| j.failed()).count() as i64;
        let status = if jobs_failed > 0 {
            "Failed"
        } else if end_ms.is_none() {
            "Incomplete"
        } else {
            "Succeeded"
        }
        .to_string();

        // ---- stage timeline ----
        for st in stages.iter_mut() {
            if duration_ms > 0 {
                if let Some(sub) = st.submit_ms {
                    let end = st.complete_ms.unwrap_or(last_seen);
                    st.timeline_left_pct =
                        (((sub - start_ms) as f64 / duration_ms as f64) * 100.0).clamp(0.0, 100.0);
                    st.timeline_width_pct = (((end - sub).max(0) as f64 / duration_ms as f64)
                        * 100.0)
                        .clamp(0.5, 100.0 - st.timeline_left_pct + 0.5);
                    st.share_of_app_pct =
                        ((st.duration_ms as f64 / duration_ms as f64) * 100.0).min(100.0);
                }
            }
        }

        let app_name = {
            let n = s(&app_row, "app_name");
            if n.is_empty() {
                app_id.to_string()
            } else {
                n
            }
        };

        let total_run: f64 = stages.iter().map(|s| s.total_run_ms).sum();
        let total_gc: f64 = stages.iter().map(|s| s.gc_ms).sum();
        let spill: f64 = stages.iter().map(|s| s.spill_disk_bytes).sum();
        let shuffle_read: f64 = stages.iter().map(|s| s.shuffle_read_bytes).sum();
        let shuffle_write: f64 = stages.iter().map(|s| s.shuffle_write_bytes).sum();
        let input: f64 = stages.iter().map(|s| s.input_bytes).sum();
        let gc_pct = pct(total_gc, total_run);

        let mut summary = AppSummary {
            app_id: app_id.to_string(),
            app_name: app_name.clone(),
            spark_app_id: s(&app_row, "spark_app_id"),
            user: s(&app_row, "app_user"),
            spark_version: s(&app_row, "spark_version"),
            start_ms,
            end_ms,
            duration_ms,
            status,
            jobs_total: jobs.iter().filter(|j| !j.result.is_empty()).count() as i64,
            jobs_failed,
            stages_total: stages.len() as i64,
            stages_failed: stages.iter().filter(|s| s.status == "Failed").count() as i64,
            tasks_total: stages.iter().map(|s| s.tasks_run).sum(),
            tasks_failed: stages.iter().map(|s| s.tasks_failed).sum(),
            executors_added: executors.iter().filter(|e| e.added_ms.is_some()).count() as i64,
            executors_lost: executors.iter().filter(|e| e.lost).count() as i64,
            gc_pct,
            spill_bytes: spill,
            shuffle_read_bytes: shuffle_read,
            shuffle_write_bytes: shuffle_write,
            input_bytes: input,
            health: "ok".to_string(),
            critical_count: 0,
            warning_count: 0,
            top_issue: String::new(),
            start_display: fmt_timestamp(start_ms),
            duration_display: fmt_duration(duration_ms as f64),
            spill_display: fmt_bytes(spill),
            shuffle_display: fmt_bytes(shuffle_read + shuffle_write),
            input_display: fmt_bytes(input),
            gc_display: if total_run > 0.0 {
                format!("{:.1}%", gc_pct)
            } else {
                "–".to_string()
            },
        };

        let mut findings = detect(
            &summary,
            &mut stages,
            &jobs,
            &task_failures,
            &executors,
            &config,
            total_run,
        );
        for f in findings.iter_mut() {
            f.app_id = app_id.to_string();
            f.app_name = app_name.clone();
        }
        findings.sort_by_key(|f| f.severity);

        summary.critical_count = findings
            .iter()
            .filter(|f| f.severity == Severity::Critical)
            .count();
        summary.warning_count = findings
            .iter()
            .filter(|f| f.severity == Severity::Warning)
            .count();
        summary.health = if summary.critical_count > 0 {
            "critical"
        } else if summary.warning_count > 0 {
            "warning"
        } else {
            "ok"
        }
        .to_string();
        summary.top_issue = findings
            .iter()
            .find(|f| f.severity != Severity::Info)
            .map(|f| f.title.clone())
            .unwrap_or_default();

        AppDetail {
            summary,
            findings,
            stages,
            jobs,
            task_failures,
            executors,
            config,
        }
    }
}

// ============================================================================
// Row builders
// ============================================================================

fn build_jobs(rows: &[Value]) -> Vec<JobDiag> {
    let mut map: HashMap<i64, JobDiag> = HashMap::new();
    for r in rows {
        let Some(id) = i_opt(r, "job_id") else {
            continue;
        };
        let job = map.entry(id).or_insert_with(|| JobDiag {
            job_id: id,
            result: String::new(),
            error: String::new(),
            stage_ids: String::new(),
            submit_ms: None,
            complete_ms: None,
            duration_display: String::new(),
        });
        if s(r, "event_type") == "SparkListenerJobStart" {
            job.submit_ms = i_opt(r, "submit_ms");
            job.stage_ids = s(r, "stage_ids")
                .trim_matches(|c| c == '[' || c == ']')
                .replace(',', ", ");
        } else {
            job.complete_ms = i_opt(r, "complete_ms");
            job.result = s(r, "result");
            job.error = s(r, "error");
        }
    }
    let mut jobs: Vec<JobDiag> = map.into_values().collect();
    for job in jobs.iter_mut() {
        if job.result.is_empty() {
            job.result = "Running/Unknown".to_string();
        }
        job.duration_display = match (job.submit_ms, job.complete_ms) {
            (Some(a), Some(b)) => fmt_duration((b - a) as f64),
            _ => "–".to_string(),
        };
    }
    jobs.sort_by_key(|j| j.job_id);
    jobs
}

fn build_stages(stage_rows: &[Value], task_rows: &[Value]) -> Vec<StageDiag> {
    // Key: (stage id, attempt); completed events override submitted ones
    let mut map: HashMap<(i64, i64), StageDiag> = HashMap::new();
    for r in stage_rows {
        let Some(id) = i_opt(r, "stage_id") else {
            continue;
        };
        let attempt = i_opt(r, "attempt").unwrap_or(0);
        let completed = s(r, "event_type") == "SparkListenerStageCompleted";
        let st = map
            .entry((id, attempt))
            .or_insert_with(|| empty_stage(id, attempt));
        if st.name.is_empty() {
            st.name = s(r, "name");
        }
        st.num_tasks = st.num_tasks.max(i_opt(r, "num_tasks").unwrap_or(0));
        if st.submit_ms.is_none() {
            st.submit_ms = i_opt(r, "submit_ms");
        }
        if completed {
            st.complete_ms = i_opt(r, "complete_ms");
            st.failure_reason = s(r, "failure_reason");
            st.status = if st.failure_reason.is_empty() {
                "Completed".to_string()
            } else {
                "Failed".to_string()
            };
        }
    }

    for r in task_rows {
        let Some(id) = i_opt(r, "stage_id") else {
            continue;
        };
        let attempt = i_opt(r, "attempt").unwrap_or(0);
        let st = map
            .entry((id, attempt))
            .or_insert_with(|| empty_stage(id, attempt));
        st.tasks_run = i(r, "tasks");
        st.tasks_failed = i(r, "failed");
        st.tasks_killed = i(r, "killed");
        st.task_median_ms = f(r, "median_ms");
        st.task_p95_ms = f(r, "p95_ms");
        st.task_max_ms = f(r, "max_ms");
        st.total_run_ms = f(r, "run_ms");
        st.gc_ms = f(r, "gc_ms");
        st.spill_memory_bytes = f(r, "mspill");
        st.spill_disk_bytes = f(r, "dspill");
        st.shuffle_read_bytes = f(r, "shuffle_read");
        st.fetch_wait_ms = f(r, "fetch_wait");
        st.shuffle_write_bytes = f(r, "shuffle_write");
        st.input_bytes = f(r, "input_bytes");
        st.output_bytes = f(r, "output_bytes");
        st.peak_exec_memory_bytes = f(r, "peak_mem");
    }

    let mut stages: Vec<StageDiag> = map.into_values().collect();
    for st in stages.iter_mut() {
        st.duration_ms = match (st.submit_ms, st.complete_ms) {
            (Some(a), Some(b)) => (b - a).max(0),
            _ => 0,
        };
        st.skew_ratio = if st.task_median_ms > 0.0 {
            st.task_max_ms / st.task_median_ms
        } else {
            0.0
        };
        st.gc_pct = pct(st.gc_ms, st.total_run_ms);
        st.duration_display = if st.duration_ms > 0 {
            fmt_duration(st.duration_ms as f64)
        } else {
            "–".to_string()
        };
        st.median_display = fmt_duration(st.task_median_ms);
        st.max_display = fmt_duration(st.task_max_ms);
        st.spill_display = fmt_bytes(st.spill_disk_bytes);
        st.shuffle_read_display = fmt_bytes(st.shuffle_read_bytes);
        st.shuffle_write_display = fmt_bytes(st.shuffle_write_bytes);
        st.input_display = fmt_bytes(st.input_bytes);
        st.gc_display = if st.total_run_ms > 0.0 {
            format!("{:.1}%", st.gc_pct)
        } else {
            "–".to_string()
        };
        st.skew_display = if st.skew_ratio > 0.0 {
            format!("{:.1}×", st.skew_ratio)
        } else {
            "–".to_string()
        };
    }
    stages.sort_by_key(|s| (s.submit_ms.unwrap_or(i64::MAX), s.stage_id, s.attempt));
    stages
}

fn empty_stage(stage_id: i64, attempt: i64) -> StageDiag {
    StageDiag {
        stage_id,
        attempt,
        name: String::new(),
        status: "Running/Unknown".to_string(),
        failure_reason: String::new(),
        num_tasks: 0,
        tasks_run: 0,
        tasks_failed: 0,
        tasks_killed: 0,
        submit_ms: None,
        complete_ms: None,
        duration_ms: 0,
        task_median_ms: 0.0,
        task_p95_ms: 0.0,
        task_max_ms: 0.0,
        skew_ratio: 0.0,
        total_run_ms: 0.0,
        gc_ms: 0.0,
        gc_pct: 0.0,
        spill_memory_bytes: 0.0,
        spill_disk_bytes: 0.0,
        shuffle_read_bytes: 0.0,
        shuffle_write_bytes: 0.0,
        fetch_wait_ms: 0.0,
        input_bytes: 0.0,
        output_bytes: 0.0,
        peak_exec_memory_bytes: 0.0,
        share_of_app_pct: 0.0,
        timeline_left_pct: 0.0,
        timeline_width_pct: 0.0,
        flag: String::new(),
        flags: Vec::new(),
        duration_display: String::new(),
        median_display: String::new(),
        max_display: String::new(),
        spill_display: String::new(),
        shuffle_read_display: String::new(),
        shuffle_write_display: String::new(),
        input_display: String::new(),
        gc_display: String::new(),
        skew_display: String::new(),
    }
}

fn build_failures(rows: &[Value]) -> Vec<TaskFailureGroup> {
    rows.iter()
        .map(|r| {
            let reason = s(r, "reason");
            let error_class = s(r, "error_class");
            let message = s(r, "message");
            let hint = failure_hint(&reason, &error_class, &message);
            TaskFailureGroup {
                reason,
                error_class,
                message,
                count: i(r, "n"),
                stages: s(r, "stages"),
                executors: s(r, "executors"),
                stack_trace: s(r, "stack"),
                hint,
            }
        })
        .collect()
}

fn build_executors(rows: &[Value], task_rows: &[Value]) -> Vec<ExecutorDiag> {
    let mut map: HashMap<String, ExecutorDiag> = HashMap::new();
    let new = |id: &str| ExecutorDiag {
        executor_id: id.to_string(),
        host: String::new(),
        cores: 0,
        added_ms: None,
        removed_ms: None,
        removed_reason: String::new(),
        tasks: 0,
        failed_tasks: 0,
        run_ms: 0.0,
        gc_ms: 0.0,
        gc_display: String::new(),
        run_display: String::new(),
        lost: false,
    };
    for r in rows {
        let id = s(r, "executor_id");
        if id.is_empty() {
            continue;
        }
        let e = map.entry(id.clone()).or_insert_with(|| new(&id));
        if s(r, "event_type") == "SparkListenerExecutorAdded" {
            e.added_ms = i_opt(r, "ts");
            e.host = s(r, "host");
            e.cores = i(r, "cores");
        } else {
            e.removed_ms = i_opt(r, "ts");
            e.removed_reason = s(r, "removed_reason");
        }
    }
    for r in task_rows {
        let id = s(r, "executor_id");
        if id.is_empty() {
            continue;
        }
        let e = map.entry(id.clone()).or_insert_with(|| new(&id));
        e.tasks = i(r, "tasks");
        e.failed_tasks = i(r, "failed");
        e.run_ms = f(r, "run_ms");
        e.gc_ms = f(r, "gc_ms");
    }
    let mut execs: Vec<ExecutorDiag> = map.into_values().collect();
    for e in execs.iter_mut() {
        e.lost = e.removed_ms.is_some() && !is_benign_removal(&e.removed_reason);
        e.run_display = fmt_duration(e.run_ms);
        e.gc_display = if e.run_ms > 0.0 {
            format!("{:.1}%", pct(e.gc_ms, e.run_ms))
        } else {
            "–".to_string()
        };
    }
    execs.sort_by(|a, b| {
        b.lost
            .cmp(&a.lost)
            .then(b.failed_tasks.cmp(&a.failed_tasks))
            .then(natural_key(&a.executor_id).cmp(&natural_key(&b.executor_id)))
    });
    execs
}

fn build_config(rows: &[Value]) -> Vec<ConfigEntry> {
    let Some(row) = rows.first() else {
        return Vec::new();
    };
    INTERESTING_CONFIG
        .iter()
        .enumerate()
        .filter_map(|(idx, key)| {
            let v = s(row, &format!("c{}", idx));
            (!v.is_empty()).then(|| ConfigEntry {
                key: key.to_string(),
                value: v,
            })
        })
        .collect()
}

// ============================================================================
// Detection rules
// ============================================================================

#[allow(clippy::too_many_arguments)]
fn detect(
    app: &AppSummary,
    stages: &mut [StageDiag],
    jobs: &[JobDiag],
    failures: &[TaskFailureGroup],
    executors: &[ExecutorDiag],
    config: &[ConfigEntry],
    total_run_ms: f64,
) -> Vec<Finding> {
    let mut out = Vec::new();
    let cfg = |k: &str| {
        config
            .iter()
            .find(|c| c.key == k)
            .map(|c| c.value.clone())
            .unwrap_or_else(|| "unset".to_string())
    };
    let push = |out: &mut Vec<Finding>,
                sev: Severity,
                cat: &str,
                title: String,
                evidence: String,
                explanation: &str,
                rec: String,
                stage: Option<i64>| {
        out.push(Finding {
            severity: sev,
            category: cat.to_string(),
            title,
            evidence,
            explanation: explanation.to_string(),
            recommendation: rec,
            app_id: String::new(),
            app_name: String::new(),
            stage_id: stage,
        })
    };

    // ---- Failed jobs ----
    for job in jobs.iter().filter(|j| j.failed()) {
        push(
            &mut out,
            Severity::Critical,
            "Failure",
            format!("Job {} failed", job.job_id),
            if job.error.is_empty() {
                format!("Result: {}", job.result)
            } else {
                first_line(&job.error, 300)
            },
            "A failed job usually means the application did not produce its output. The root cause is typically the first failed stage or the most frequent task error below.",
            "Open the failed stage and the task failure groups to find the underlying exception; fix that first, then re-run.".to_string(),
            None,
        );
    }

    // ---- Incomplete application ----
    if app.end_ms.is_none() && app.jobs_failed == 0 {
        push(
            &mut out,
            Severity::Warning,
            "Failure",
            "Application did not finish cleanly".to_string(),
            "No ApplicationEnd event found in the event log".to_string(),
            "Either the application is still running, or the driver was killed (OOM, preemption, container eviction) before it could write the final event.",
            "If the app is not running anymore, check the driver logs / container exit code. Consider raising spark.driver.memory if the driver was OOM-killed.".to_string(),
            None,
        );
    }

    // ---- Failed stages ----
    for st in stages.iter().filter(|s| s.status == "Failed") {
        push(
            &mut out,
            Severity::Critical,
            "Failure",
            format!("Stage {} failed", st.stage_id),
            first_line(&st.failure_reason, 300),
            "Spark aborts a stage after a task has failed spark.task.maxFailures times (default 4) or on repeated fetch failures.",
            failure_hint("", "", &st.failure_reason),
            Some(st.stage_id),
        );
    }

    // ---- Task failures, grouped by cause ----
    for g in failures.iter().filter(|g| g.reason != "TaskKilled") {
        let sev = if g.reason == "ExecutorLostFailure" || g.count >= 4 {
            Severity::Critical
        } else {
            Severity::Warning
        };
        push(
            &mut out,
            sev,
            "Task failures",
            format!(
                "{} task failure{}: {}",
                g.count,
                if g.count == 1 { "" } else { "s" },
                truncate(&g.headline(), 90)
            ),
            format!(
                "Reason {} · stages {} · executors {}",
                g.reason,
                if g.stages.is_empty() { "–" } else { &g.stages },
                if g.executors.is_empty() {
                    "–"
                } else {
                    &g.executors
                }
            ),
            "Every failed task is retried, wasting compute; repeated failures eventually abort the stage.",
            g.hint.clone(),
            None,
        );
    }

    // ---- Lost executors ----
    let lost: Vec<&ExecutorDiag> = executors.iter().filter(|e| e.lost).collect();
    if !lost.is_empty() {
        let reasons: Vec<String> = lost
            .iter()
            .take(3)
            .map(|e| format!("#{}: {}", e.executor_id, first_line(&e.removed_reason, 120)))
            .collect();
        let oom = lost.iter().any(|e| {
            let r = e.removed_reason.to_lowercase();
            r.contains("137") || r.contains("oom") || r.contains("memory")
        });
        push(
            &mut out,
            if lost.len() >= 2 || oom {
                Severity::Critical
            } else {
                Severity::Warning
            },
            "Executors",
            format!(
                "{} executor{} lost",
                lost.len(),
                if lost.len() == 1 { "" } else { "s" }
            ),
            reasons.join(" · "),
            "Losing executors throws away their cached and shuffle data, forcing stages to be recomputed.",
            if oom {
                format!(
                    "Executors look memory-killed. Increase spark.executor.memoryOverhead (now {}) or spark.executor.memory (now {}), or reduce spark.executor.cores (now {}) so each task gets more memory.",
                    cfg("spark.executor.memoryOverhead"),
                    cfg("spark.executor.memory"),
                    cfg("spark.executor.cores")
                )
            } else {
                "Check cluster manager / node events (preemption, spot reclaim, node failure). Enable an external shuffle service or decommissioning so shuffle data survives executor loss.".to_string()
            },
            None,
        );
    }

    // ---- Per-stage performance rules ----
    let app_dur = app.duration_ms.max(1) as f64;
    let mut longest: Option<(i64, i64)> = None;
    for st in stages.iter_mut() {
        let mut flags: Vec<(Severity, String)> = Vec::new();

        // Data skew / stragglers
        if st.tasks_run >= SKEW_MIN_TASKS
            && st.skew_ratio >= SKEW_WARN_RATIO
            && st.task_max_ms - st.task_median_ms >= SKEW_MIN_GAP_MS
        {
            let sev = if st.skew_ratio >= SKEW_CRIT_RATIO && st.task_max_ms >= 60_000.0 {
                Severity::Critical
            } else {
                Severity::Warning
            };
            flags.push((sev, "Skew".to_string()));
            push(
                &mut out,
                sev,
                "Data skew",
                format!("Data skew in stage {}", st.stage_id),
                format!(
                    "Slowest task {} vs median {} ({:.1}× slower) across {} tasks",
                    fmt_duration(st.task_max_ms),
                    fmt_duration(st.task_median_ms),
                    st.skew_ratio,
                    st.tasks_run
                ),
                "One or a few partitions hold much more data than the rest, so the whole stage waits on a handful of straggler tasks.",
                format!(
                    "Enable AQE skew handling (spark.sql.adaptive.enabled={}, spark.sql.adaptive.skewJoin.enabled={}), salt hot join keys, or repartition on a higher-cardinality column.",
                    cfg("spark.sql.adaptive.enabled"),
                    cfg("spark.sql.adaptive.skewJoin.enabled")
                ),
                Some(st.stage_id),
            );
        }

        // Disk spill
        if st.spill_disk_bytes > 0.0 {
            let sev = if st.spill_disk_bytes >= SPILL_CRIT_BYTES {
                Severity::Critical
            } else {
                Severity::Warning
            };
            flags.push((sev, "Spill".to_string()));
            push(
                &mut out,
                sev,
                "Memory spill",
                format!("Stage {} spilled {} to disk", st.stage_id, fmt_bytes(st.spill_disk_bytes)),
                format!(
                    "{} spilled to disk ({} in memory before serialization), peak execution memory {}",
                    fmt_bytes(st.spill_disk_bytes),
                    fmt_bytes(st.spill_memory_bytes),
                    fmt_bytes(st.peak_exec_memory_bytes)
                ),
                "Tasks ran out of execution memory and had to write intermediate data to local disk, which is much slower than memory.",
                format!(
                    "Use more, smaller partitions (spark.sql.shuffle.partitions now {}) or give each task more memory: raise spark.executor.memory (now {}) or lower spark.executor.cores (now {}).",
                    cfg("spark.sql.shuffle.partitions"),
                    cfg("spark.executor.memory"),
                    cfg("spark.executor.cores")
                ),
                Some(st.stage_id),
            );
        }

        // GC pressure
        if st.total_run_ms >= GC_MIN_RUN_MS && st.gc_pct >= GC_WARN_PCT {
            let sev = if st.gc_pct >= GC_CRIT_PCT {
                Severity::Critical
            } else {
                Severity::Warning
            };
            flags.push((sev, "GC".to_string()));
            push(
                &mut out,
                sev,
                "GC pressure",
                format!("High GC time in stage {} ({:.0}%)", st.stage_id, st.gc_pct),
                format!(
                    "{} of {} task time spent in JVM garbage collection",
                    fmt_duration(st.gc_ms),
                    fmt_duration(st.total_run_ms)
                ),
                "Executors are close to their heap limit, so the JVM keeps collecting garbage instead of doing work. This often precedes OOM errors.",
                format!(
                    "Increase spark.executor.memory (now {}), reduce cached data, avoid collecting large objects per task, or switch to G1GC (-XX:+UseG1GC).",
                    cfg("spark.executor.memory")
                ),
                Some(st.stage_id),
            );
        }

        // Shuffle fetch wait
        let fetch_pct = pct(st.fetch_wait_ms, st.total_run_ms);
        if st.total_run_ms >= GC_MIN_RUN_MS && fetch_pct >= FETCH_WAIT_WARN_PCT {
            flags.push((Severity::Warning, "Shuffle wait".to_string()));
            push(
                &mut out,
                Severity::Warning,
                "Shuffle",
                format!("Stage {} waits on shuffle fetches ({:.0}%)", st.stage_id, fetch_pct),
                format!(
                    "{} of {} task time blocked fetching {} of shuffle data",
                    fmt_duration(st.fetch_wait_ms),
                    fmt_duration(st.total_run_ms),
                    fmt_bytes(st.shuffle_read_bytes)
                ),
                "Tasks are idle while waiting for shuffle blocks over the network — usually a network or disk bottleneck on the nodes serving shuffle data.",
                "Reduce shuffle volume (filter/aggregate earlier, broadcast small tables), or check node network/disk saturation.".to_string(),
                Some(st.stage_id),
            );
        }

        if st.tasks_failed > 0 {
            flags.push((Severity::Critical, format!("{} failed", st.tasks_failed)));
        }
        if st.status == "Failed" {
            flags.push((Severity::Critical, "Failed".to_string()));
        }

        if longest.map(|(_, d)| st.duration_ms > d).unwrap_or(true) {
            longest = Some((st.stage_id, st.duration_ms));
        }

        st.flag = flags
            .iter()
            .map(|(s, _)| *s)
            .min()
            .map(|s| s.css().to_string())
            .unwrap_or_default();
        st.flags = flags.into_iter().map(|(_, l)| l).collect();
    }

    // ---- Dominant stage (where the time went) ----
    if let Some((id, dur)) = longest {
        let share = dur as f64 / app_dur * 100.0;
        if dur >= BOTTLENECK_MIN_MS && share >= BOTTLENECK_SHARE_PCT {
            if let Some(st) = stages.iter_mut().find(|s| s.stage_id == id) {
                st.flags.insert(0, "Bottleneck".to_string());
                if st.flag.is_empty() {
                    st.flag = "info".to_string();
                }
                push(
                    &mut out,
                    Severity::Info,
                    "Bottleneck",
                    format!("Stage {} takes {:.0}% of the runtime", id, share),
                    format!(
                        "{} of {} total · {} tasks · {}",
                        fmt_duration(dur as f64),
                        fmt_duration(app_dur),
                        st.tasks_run,
                        st.short_name()
                    ),
                    "This is where most of the wall-clock time goes; optimising anything else will have limited impact.",
                    "Look at this stage's skew, spill and shuffle columns. If tasks are uniform but few, increase parallelism; if input is large, push filters down / prune columns.".to_string(),
                    Some(id),
                );
            }
        }
    }

    // ---- Application-wide GC (only when no stage-level GC finding already explains it) ----
    if total_run_ms >= GC_MIN_RUN_MS
        && app.gc_pct >= GC_WARN_PCT
        && !out.iter().any(|f| f.category == "GC pressure")
    {
        push(
            &mut out,
            Severity::Warning,
            "GC pressure",
            format!("High GC time overall ({:.0}%)", app.gc_pct),
            format!("{:.1}% of executor time spent in garbage collection", app.gc_pct),
            "Executors spend a meaningful share of time collecting garbage instead of processing data.",
            format!(
                "Increase spark.executor.memory (now {}) or reduce memory held per task.",
                cfg("spark.executor.memory")
            ),
            None,
        );
    }

    out
}

/// Turn a failure reason / exception into a concrete next step
fn failure_hint(reason: &str, class: &str, message: &str) -> String {
    let text = format!("{} {} {}", reason, class, message).to_lowercase();
    if text.contains("outofmemory") || text.contains("java heap space") {
        "Executor JVM ran out of heap. Increase spark.executor.memory, use more shuffle partitions so each task handles less data, or avoid collecting large structures per task.".to_string()
    } else if text.contains("exit code 137")
        || text.contains("exit status 137")
        || text.contains("oomkilled")
        || text.contains("exceeding memory limits")
        || text.contains("killed by external signal")
    {
        "Container was killed by the cluster manager for exceeding its memory limit. Increase spark.executor.memoryOverhead (off-heap, Python, native buffers) rather than heap.".to_string()
    } else if reason == "FetchFailed"
        || text.contains("fetchfailed")
        || text.contains("metadatafetchfailed")
    {
        "Shuffle data could not be fetched — usually because the executor holding it died. Fix the executor loss first; enable the external shuffle service or graceful decommissioning.".to_string()
    } else if reason == "ExecutorLostFailure" || text.contains("executor lost") {
        "The executor running this task disappeared (OOM-kill, preemption or node failure). Check the 'Executors' section for the removal reason.".to_string()
    } else if text.contains("filenotfound") || text.contains("no such file") {
        "Input path is missing. Check that upstream jobs produced their output and that paths/partitions are correct.".to_string()
    } else if text.contains("accesscontrol")
        || text.contains("permission denied")
        || text.contains("access denied")
        || text.contains("403")
    {
        "Permission problem accessing storage. Verify the job's IAM role / Kerberos principal / ACLs for the paths involved.".to_string()
    } else if text.contains("timeout") || text.contains("timed out") {
        "A network call timed out. Check for overloaded executors (long GC pauses) or raise spark.network.timeout.".to_string()
    } else if text.contains("nullpointer")
        || text.contains("numberformat")
        || text.contains("classcast")
        || text.contains("illegalargument")
        || text.contains("arithmetic")
    {
        "This looks like a bug or bad input data in application code. Inspect the stack trace and the input records for that partition.".to_string()
    } else if text.contains("python") || text.contains("pyspark") {
        "Error raised in Python worker code. Inspect the Python traceback in the stack trace below."
            .to_string()
    } else if reason == "TaskKilled" {
        "Tasks were killed intentionally (speculation, job cancellation or stage abort). Usually harmless on its own.".to_string()
    } else if message.is_empty() && class.is_empty() {
        "Inspect the executor logs for this stage to find the underlying error.".to_string()
    } else {
        "Inspect the stack trace to find the failing operation in your code.".to_string()
    }
}

fn is_benign_removal(reason: &str) -> bool {
    let r = reason.to_lowercase();
    r.is_empty()
        || r.contains("idle")
        || r.contains("dynamic allocation")
        || r.contains("decommission")
        || r.contains("application finished")
        || r.contains("stopped")
        || r.contains("shutdown")
}

// ============================================================================
// Helpers
// ============================================================================

fn s(row: &Value, key: &str) -> String {
    match row.get(key) {
        Some(Value::String(v)) => v.clone(),
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

fn i_opt(row: &Value, key: &str) -> Option<i64> {
    match row.get(key)? {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(v) => v.parse().ok(),
        _ => None,
    }
}

fn i(row: &Value, key: &str) -> i64 {
    i_opt(row, key).unwrap_or(0)
}

fn f(row: &Value, key: &str) -> f64 {
    match row.get(key) {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(Value::String(v)) => v.parse().unwrap_or(0.0),
        _ => 0.0,
    }
}

fn pct(part: f64, whole: f64) -> f64 {
    if whole > 0.0 {
        part / whole * 100.0
    } else {
        0.0
    }
}

fn natural_key(id: &str) -> (i64, String) {
    (id.parse::<i64>().unwrap_or(-1), id.to_string())
}

fn truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        text.to_string()
    } else {
        let t: String = text.chars().take(max.saturating_sub(1)).collect();
        format!("{}…", t)
    }
}

fn first_line(text: &str, max: usize) -> String {
    truncate(text.lines().next().unwrap_or("").trim(), max)
}

fn short_class(class: &str) -> String {
    class.rsplit('.').next().unwrap_or(class).to_string()
}

pub fn fmt_bytes(bytes: f64) -> String {
    if bytes <= 0.0 {
        "–".to_string()
    } else if bytes >= GB {
        format!("{:.1} GB", bytes / GB)
    } else if bytes >= MB {
        format!("{:.1} MB", bytes / MB)
    } else if bytes >= KB {
        format!("{:.0} KB", bytes / KB)
    } else {
        format!("{:.0} B", bytes)
    }
}

pub fn fmt_duration(ms: f64) -> String {
    if ms <= 0.0 {
        return "–".to_string();
    }
    let secs = ms / 1000.0;
    if secs < 1.0 {
        format!("{:.0} ms", ms)
    } else if secs < 60.0 {
        format!("{:.1} s", secs)
    } else if secs < 3600.0 {
        format!("{}m {:02}s", (secs / 60.0) as i64, (secs % 60.0) as i64)
    } else {
        format!(
            "{}h {:02}m",
            (secs / 3600.0) as i64,
            ((secs % 3600.0) / 60.0) as i64
        )
    }
}

fn fmt_timestamp(ms: i64) -> String {
    use chrono::{TimeZone, Utc};
    if ms <= 0 {
        return "–".to_string();
    }
    Utc.timestamp_millis_opt(ms)
        .single()
        .map(|d| d.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| "–".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_values() {
        assert_eq!(fmt_bytes(0.0), "–");
        assert_eq!(fmt_bytes(2.5 * GB), "2.5 GB");
        assert_eq!(fmt_duration(500.0), "500 ms");
        assert_eq!(fmt_duration(90_000.0), "1m 30s");
        assert_eq!(fmt_duration(3_900_000.0), "1h 05m");
    }

    #[test]
    fn hints_map_common_failures() {
        assert!(failure_hint(
            "ExceptionFailure",
            "java.lang.OutOfMemoryError",
            "Java heap space"
        )
        .contains("spark.executor.memory"));
        assert!(failure_hint(
            "ExecutorLostFailure",
            "",
            "Container killed with exit code 137"
        )
        .contains("memoryOverhead"));
        assert!(failure_hint("FetchFailed", "", "").contains("shuffle"));
    }

    #[test]
    fn json_path_quotes_keys_with_spaces() {
        assert_eq!(
            j(&["Task Metrics", "JVM GC Time"]),
            "json_extract_string(raw_data, '$.\"Task Metrics\".\"JVM GC Time\"')"
        );
    }

    #[test]
    fn benign_executor_removals() {
        assert!(is_benign_removal("Executor idle timeout"));
        assert!(!is_benign_removal(
            "Container killed by YARN for exceeding memory limits"
        ));
    }
}
