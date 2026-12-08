//! Verifies the troubleshooting diagnostics against a synthetic failing application
//! (OOM task failures, a YARN-killed executor, data skew, disk spill and GC pressure)
//! and a healthy real-world event log.

use anyhow::Result;
use serde_json::Value;
use spark_history_server::{
    diagnostics::{self, Severity},
    storage::{HistoryProvider, SparkEvent, StorageBackendFactory, StorageConfig},
};

async fn load(provider: &HistoryProvider, path: &str, app_id: &str, first_id: i64) -> Result<i64> {
    let content = std::fs::read_to_string(path)?;
    let mut events = Vec::new();
    let mut id = first_id;
    for line in content.lines().filter(|l| !l.trim().is_empty()) {
        let json: Value = serde_json::from_str(line)?;
        events.push(SparkEvent::from_json(&json, app_id, id)?);
        id += 1;
    }
    provider.insert_events_batch(events).await?;
    Ok(id)
}

async fn setup() -> Result<(HistoryProvider, tempfile::TempDir)> {
    let dir = tempfile::tempdir()?;
    let provider = StorageBackendFactory::create_backend(StorageConfig::DuckDB {
        database_path: dir.path().join("events.db").to_string_lossy().to_string(),
        num_workers: 4,
        batch_size: 1000,
    })
    .await?;
    let next = load(
        &provider,
        "tests/fixtures/failing_app_events.jsonl",
        "spark-orders",
        1,
    )
    .await?;
    load(
        &provider,
        "test-data/spark-events/eventlog_v2_spark-bcec39f6201b42b9925124595baad260/events_1_spark-bcec39f6201b42b9925124595baad260",
        "spark-pi",
        next,
    )
    .await?;
    Ok((provider, dir))
}

#[tokio::test]
async fn detects_failures_and_bottlenecks() -> Result<()> {
    let (provider, _dir) = setup().await?;

    let d = diagnostics::app_detail(&provider, "spark-orders")
        .await?
        .expect("app should exist");
    let s = &d.summary;
    assert_eq!(s.app_name, "daily-orders-etl");
    assert_eq!(s.status, "Failed");
    assert_eq!(s.health, "critical");
    assert_eq!(s.jobs_failed, 1);
    assert_eq!(s.stages_failed, 1);
    assert_eq!(s.tasks_failed, 6);
    assert_eq!(s.executors_lost, 1);

    let has = |cat: &str, stage: Option<i64>| {
        d.findings
            .iter()
            .any(|f| f.category == cat && (stage.is_none() || f.stage_id == stage))
    };
    assert!(has("Failure", None), "failed job/stage finding");
    assert!(has("Task failures", None), "grouped task failures");
    assert!(has("Executors", None), "lost executor");
    assert!(has("Data skew", Some(1)), "skew in stage 1");
    assert!(has("Memory spill", Some(1)), "spill in stage 1");
    assert!(has("GC pressure", Some(1)), "GC in stage 1");
    assert!(has("Bottleneck", Some(1)), "stage 1 dominates runtime");
    // Findings are ordered most severe first
    assert_eq!(d.findings[0].severity, Severity::Critical);

    let oom = d
        .task_failures
        .iter()
        .find(|g| g.error_class.contains("OutOfMemoryError"))
        .expect("OOM failure group");
    assert_eq!(oom.count, 4);
    assert!(oom.hint.contains("spark.executor.memory"));
    assert!(d
        .task_failures
        .iter()
        .any(|g| g.reason == "ExecutorLostFailure" && g.hint.contains("memoryOverhead")));

    let stage1 = d.stages.iter().find(|s| s.stage_id == 1).unwrap();
    assert!(stage1.skew_ratio > 10.0);
    assert!(stage1.flags.iter().any(|f| f == "Skew"));
    assert!(d
        .config
        .iter()
        .any(|c| c.key == "spark.executor.memory" && c.value == "4g"));
    Ok(())
}

#[tokio::test]
async fn healthy_app_and_overview() -> Result<()> {
    let (provider, _dir) = setup().await?;

    let pi = diagnostics::app_detail(&provider, "spark-pi")
        .await?
        .expect("app should exist");
    assert_eq!(pi.summary.status, "Succeeded");
    assert_eq!(pi.summary.health, "ok");
    assert!(pi.findings.iter().all(|f| f.severity == Severity::Info));

    let o = diagnostics::overview(&provider).await?;
    assert_eq!(o.total_apps, 2);
    assert_eq!(o.failed_apps, 1);
    assert_eq!(o.healthy_apps, 1);
    // Problem apps are listed first
    assert_eq!(o.apps[0].app_id, "spark-orders");
    assert!(!o.failure_reasons.is_empty());

    assert!(diagnostics::app_detail(&provider, "missing")
        .await?
        .is_none());
    Ok(())
}
