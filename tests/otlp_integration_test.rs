use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use flate2::write::GzEncoder;
use flate2::Compression;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    metric, number_data_point, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Notify;

use spark_history_server::analytics_api::{
    AnalyticsQuery, CostOptimization, CrossAppSummary, EfficiencyAnalysis, PerformanceTrend,
    ResourceHog, ResourceUsageSummary, TaskDistribution,
};
use spark_history_server::api::create_app_with_otlp;
use spark_history_server::config::OtlpConfig;
use spark_history_server::models::ApplicationInfo;
use spark_history_server::otlp::{
    spawn_otlp_grpc_server, start_otlp_processor, OtelWriteBatch, OtlpProcessorHandle,
};
use spark_history_server::storage::backend_trait::{
    AnalyticalStorageBackend, BackendStats, StorageBackendType,
};
use spark_history_server::storage::{HistoryProvider, StorageBackendFactory, StorageConfig};

fn kv_str(k: &str, v: &str) -> KeyValue {
    KeyValue {
        key: k.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(v.to_string())),
        }),
        ..Default::default()
    }
}

fn kv_int(k: &str, v: i64) -> KeyValue {
    KeyValue {
        key: k.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::IntValue(v)),
        }),
        ..Default::default()
    }
}

struct TestHarness {
    _temp_dir: TempDir,
    http_base_url: String,
    grpc_endpoint: String,
    otlp_handle: OtlpProcessorHandle,
    grpc_shutdown: tokio::sync::oneshot::Sender<()>,
    http_task: tokio::task::JoinHandle<()>,
}

impl TestHarness {
    async fn start(otlp_config: OtlpConfig) -> Result<Self> {
        let temp_dir = TempDir::new()?;
        let db_path = temp_dir
            .path()
            .join("events.db")
            .to_string_lossy()
            .to_string();
        let provider = StorageBackendFactory::create_backend(StorageConfig::DuckDB {
            database_path: db_path,
            num_workers: 4,
            batch_size: 1000,
        })
        .await?;

        Self::start_with_provider(temp_dir, provider, otlp_config).await
    }

    async fn start_with_provider(
        temp_dir: TempDir,
        provider: HistoryProvider,
        otlp_config: OtlpConfig,
    ) -> Result<Self> {
        let otlp_handle = start_otlp_processor(provider.clone(), &otlp_config);
        let ingestor = otlp_handle.ingestor();

        let (grpc_addr, grpc_shutdown, _grpc_task) =
            spawn_otlp_grpc_server("127.0.0.1:0".parse::<SocketAddr>()?, ingestor.clone()).await?;

        let app = create_app_with_otlp(provider, Some(ingestor)).await?;
        let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let http_addr = http_listener.local_addr()?;
        let http_task = tokio::spawn(async move {
            let _ = axum::serve(http_listener, app).await;
        });

        Ok(Self {
            _temp_dir: temp_dir,
            http_base_url: format!("http://{}", http_addr),
            grpc_endpoint: format!("http://{}", grpc_addr),
            otlp_handle,
            grpc_shutdown,
            http_task,
        })
    }

    async fn flush(&self) -> Result<()> {
        self.otlp_handle.ingestor().flush().await
    }

    async fn shutdown(self) {
        self.http_task.abort();
        let _ = self.grpc_shutdown.send(());
        self.otlp_handle.shutdown().await;
    }
}

#[tokio::test]
async fn test_otlp_grpc_sail_cluster_end_to_end() -> Result<()> {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let harness = TestHarness::start(OtlpConfig::default()).await?;

    let mut logs_client = LogsServiceClient::connect(harness.grpc_endpoint.clone()).await?;
    let mut trace_client = TraceServiceClient::connect(harness.grpc_endpoint.clone()).await?;
    let mut metrics_client = MetricsServiceClient::connect(harness.grpc_endpoint.clone()).await?;

    // 1. Export Sail cluster lifecycle events via OTLP/gRPC Logs (sail.system)
    let sys_events = [
        r#"{"type":"session_created","session_id":"cluster-99","client_session_id":"cli-99","user_id":"zemin","status":"RUNNING","created_at":"2026-12-03T12:00:00Z"}"#,
        r#"{"type":"worker_created","session_id":"cluster-99","worker_id":1,"host":"10.0.0.11","port":50052,"status":"RUNNING","created_at":"2026-12-03T12:00:01Z"}"#,
        r#"{"type":"job_created","session_id":"cluster-99","job_id":1,"status":"RUNNING","created_at":"2026-12-03T12:00:02Z"}"#,
        r#"{"type":"stage_created","session_id":"cluster-99","job_id":1,"stage":0,"partitions":4,"inputs":[],"group":"g0","mode":"pipeline","distribution":"hash","placement":"worker","status":"ACTIVE","created_at":"2026-12-03T12:00:02Z"}"#,
        r#"{"type":"task_created","session_id":"cluster-99","job_id":1,"stage":0,"partition":0,"attempt":0,"status":"RUNNING","created_at":"2026-12-03T12:00:02Z"}"#,
        r#"{"type":"task_updated","session_id":"cluster-99","job_id":1,"stage":0,"partition":0,"attempt":0,"status":"SUCCEEDED","updated_at":"2026-12-03T12:00:03.250Z"}"#,
        r#"{"type":"stage_updated","session_id":"cluster-99","job_id":1,"stage":0,"status":"INACTIVE","updated_at":"2026-12-03T12:00:03.300Z"}"#,
        r#"{"type":"job_updated","session_id":"cluster-99","job_id":1,"status":"SUCCEEDED","updated_at":"2026-12-03T12:00:03.400Z"}"#,
        r#"{"type":"worker_updated","session_id":"cluster-99","worker_id":1,"host":"10.0.0.11","port":50052,"status":"COMPLETED","updated_at":"2026-12-03T12:00:04Z"}"#,
        r#"{"type":"session_updated","session_id":"cluster-99","status":"DELETED","updated_at":"2026-12-03T12:00:05Z"}"#,
    ];

    let log_records: Vec<LogRecord> = sys_events
        .iter()
        .enumerate()
        .map(|(i, body)| LogRecord {
            time_unix_nano: 1_764_763_200_000_000_000 + (i as u64) * 100_000_000,
            severity_text: "INFO".to_string(),
            event_name: "sail.system".to_string(),
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue((*body).to_string())),
            }),
            ..Default::default()
        })
        .collect();

    logs_client
        .export(ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "sail.driver")],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records,
                    ..Default::default()
                }],
                ..Default::default()
            }],
        })
        .await?;

    // 2. Export DataFusion operator span via OTLP/gRPC Traces
    trace_client
        .export(ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "sail.worker")],
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    spans: vec![Span {
                        trace_id: vec![0x11; 16],
                        span_id: vec![0x22; 8],
                        name: "HashJoinExec".to_string(),
                        start_time_unix_nano: 1_764_763_202_000_000_000,
                        end_time_unix_nano: 1_764_763_203_200_000_000,
                        attributes: vec![
                            kv_str("session.id", "cluster-99"),
                            kv_int("execution.job.id", 1),
                            kv_int("execution.stage", 0),
                            kv_int("execution.partition", 0),
                        ],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        })
        .await?;

    // 3. Export DataFusion operator metrics via OTLP/gRPC Metrics
    metrics_client
        .export(ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "sail.worker")],
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "execution.output_row_count".to_string(),
                        data: Some(metric::Data::Gauge(Gauge {
                            data_points: vec![NumberDataPoint {
                                time_unix_nano: 1_764_763_203_200_000_000,
                                attributes: vec![
                                    kv_str("session.id", "cluster-99"),
                                    kv_int("execution.job.id", 1),
                                    kv_int("execution.stage", 0),
                                    kv_int("execution.partition", 0),
                                    kv_int("execution.operator.id", 3),
                                    kv_str("execution.operator.name", "HashJoinExec"),
                                ],
                                value: Some(number_data_point::Value::AsInt(250_000)),
                                ..Default::default()
                            }],
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        })
        .await?;

    harness.flush().await?;

    // 4. Verify standard Spark History Server v1 endpoints
    let http = reqwest::Client::new();
    let apps: Vec<ApplicationInfo> = http
        .get(format!("{}/api/v1/applications", harness.http_base_url))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(apps.len(), 1);
    assert_eq!(apps[0].id, "sail-cluster-99");
    assert!(apps[0].name.contains("cluster-99"));
    assert_eq!(apps[0].attempts[0].spark_user, "zemin");
    assert!(apps[0].attempts[0].completed);

    let jobs: Vec<Value> = http
        .get(format!(
            "{}/api/v1/applications/sail-cluster-99/jobs",
            harness.http_base_url
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["jobId"], 1);
    assert_eq!(jobs[0]["status"], "SUCCEEDED");
    assert_eq!(jobs[0]["numCompletedTasks"], 1);

    let stages: Vec<Value> = http
        .get(format!(
            "{}/api/v1/applications/sail-cluster-99/stages",
            harness.http_base_url
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(stages.len(), 1);
    assert_eq!(stages[0]["stageId"], 0);
    assert_eq!(stages[0]["status"], "COMPLETE");
    assert_eq!(stages[0]["executorRunTime"], 1250);

    let executors: Vec<Value> = http
        .get(format!(
            "{}/api/v1/applications/sail-cluster-99/executors",
            harness.http_base_url
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(executors.len(), 1);
    assert_eq!(executors[0]["hostPort"], "10.0.0.11:50052");
    assert_eq!(executors[0]["isActive"], false);

    // 5. Verify raw OTLP inspection endpoints
    let spans: Vec<Value> = http
        .get(format!(
            "{}/api/v1/applications/sail-cluster-99/otel/spans?jobId=1",
            harness.http_base_url
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0]["name"], "HashJoinExec");
    assert_eq!(spans[0]["durationMs"], 1200);

    let metrics: Vec<Value> = http
        .get(format!(
            "{}/api/v1/applications/sail-cluster-99/otel/metrics?operatorName=HashJoinExec",
            harness.http_base_url
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(metrics.len(), 1);
    assert_eq!(metrics[0]["name"], "execution.output_row_count");
    assert_eq!(metrics[0]["valueInt"], 250_000);

    let logs: Vec<Value> = http
        .get(format!(
            "{}/api/v1/applications/sail-cluster-99/otel/logs?eventName=sail.system",
            harness.http_base_url
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(logs.len(), 10);

    harness.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_otlp_http_protobuf_gzip_and_json_local_runner_fallback() -> Result<()> {
    let harness = TestHarness::start(OtlpConfig::default()).await?;
    let http = reqwest::Client::new();

    // 1. Send gzip-compressed OTLP/HTTP protobuf trace (simulating LocalJobRunner / otel-collector)
    let trace_req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", "sail.local")],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![0xab; 16],
                    span_id: vec![0xcd; 8],
                    name: "DataSourceExec".to_string(),
                    start_time_unix_nano: 1_764_764_000_000_000_000,
                    end_time_unix_nano: 1_764_764_000_420_000_000,
                    attributes: vec![
                        kv_str("session.id", "pod-local-7"),
                        kv_int("execution.job.id", 3),
                        kv_int("execution.partition", 1),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let proto_bytes = trace_req.encode_to_vec();
    let mut gz = GzEncoder::new(Vec::new(), Compression::fast());
    gz.write_all(&proto_bytes)?;
    let gz_bytes = gz.finish()?;

    let resp = http
        .post(format!("{}/v1/traces", harness.http_base_url))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "gzip")
        .body(gz_bytes)
        .send()
        .await?;
    assert_eq!(resp.status(), 200);

    // 2. Send OTLP/HTTP JSON metrics for the same local session
    let json_metrics = json!({
        "resourceMetrics": [{
            "resource": {
                "attributes": [
                    { "key": "service.name", "value": { "stringValue": "sail.local" } }
                ]
            },
            "scopeMetrics": [{
                "metrics": [{
                    "name": "execution.spill_size",
                    "unit": "byte",
                    "gauge": {
                        "dataPoints": [{
                            "timeUnixNano": "1764764000420000000",
                            "asInt": "1048576",
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "pod-local-7" } },
                                { "key": "execution.job.id", "value": { "intValue": "3" } },
                                { "key": "execution.operator.name", "value": { "stringValue": "SortExec" } }
                            ]
                        }]
                    }
                }]
            }]
        }]
    });

    let resp = http
        .post(format!("{}/v1/metrics", harness.http_base_url))
        .header("Content-Type", "application/json")
        .json(&json_metrics)
        .send()
        .await?;
    assert_eq!(resp.status(), 200);

    // 3. Malformed protobuf payload returns 400 Bad Request
    let bad_resp = http
        .post(format!("{}/v1/traces", harness.http_base_url))
        .header("Content-Type", "application/x-protobuf")
        .body(vec![0xff, 0xff, 0xff])
        .send()
        .await?;
    assert_eq!(bad_resp.status(), 400);

    harness.flush().await?;

    // Verify synthetic app + fallback job/stage + JSON metric landed cleanly
    let app: ApplicationInfo = http
        .get(format!(
            "{}/api/v1/applications/sail-pod-local-7",
            harness.http_base_url
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(app.id, "sail-pod-local-7");
    assert!(!app.attempts[0].completed);

    let stages: Vec<Value> = http
        .get(format!(
            "{}/api/v1/applications/sail-pod-local-7/stages",
            harness.http_base_url
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(stages.len(), 1);
    assert_eq!(stages[0]["executorRunTime"], 420);

    let metrics: Vec<Value> = http
        .get(format!(
            "{}/api/v1/applications/sail-pod-local-7/otel/metrics?name=execution.spill_size",
            harness.http_base_url
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(metrics.len(), 1);
    assert_eq!(metrics[0]["valueInt"], 1_048_576);

    harness.shutdown().await;
    Ok(())
}

struct BlockingBackend {
    entered: Arc<Notify>,
    released_rx: tokio::sync::watch::Receiver<bool>,
}

#[async_trait]
impl AnalyticalStorageBackend for BlockingBackend {
    fn backend_type(&self) -> StorageBackendType {
        StorageBackendType::DuckDB
    }

    fn backend_name(&self) -> &'static str {
        "BlockingBackend"
    }

    async fn insert_events_batch(
        &self,
        _events: Vec<spark_history_server::storage::SparkEvent>,
    ) -> Result<()> {
        Ok(())
    }

    async fn insert_otel_batch(&self, _batch: OtelWriteBatch) -> Result<()> {
        self.entered.notify_one();
        let mut rx = self.released_rx.clone();
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
        Ok(())
    }

    async fn get_applications(&self, _limit: Option<usize>) -> Result<Vec<Value>> {
        Ok(vec![])
    }

    async fn get_application_summary(&self, _app_id: &str) -> Result<Option<Value>> {
        Ok(None)
    }

    async fn get_executors(&self, _app_id: &str) -> Result<Vec<Value>> {
        Ok(vec![])
    }

    async fn get_active_applications(&self, _limit: Option<usize>) -> Result<Vec<Value>> {
        Ok(vec![])
    }

    async fn health_check(&self) -> Result<bool> {
        Ok(true)
    }

    async fn get_backend_stats(&self) -> Result<BackendStats> {
        Ok(BackendStats::new(StorageBackendType::DuckDB))
    }

    async fn get_cross_app_summary(&self, _query: &AnalyticsQuery) -> Result<CrossAppSummary> {
        Ok(CrossAppSummary::default())
    }

    async fn get_performance_trends(
        &self,
        _query: &AnalyticsQuery,
    ) -> Result<Vec<PerformanceTrend>> {
        Ok(vec![])
    }

    async fn get_resource_usage(&self, _query: &AnalyticsQuery) -> Result<ResourceUsageSummary> {
        Ok(ResourceUsageSummary::default())
    }

    async fn get_task_distribution(&self, _query: &AnalyticsQuery) -> Result<TaskDistribution> {
        Ok(TaskDistribution::default())
    }

    async fn get_efficiency_analysis(
        &self,
        _query: &AnalyticsQuery,
    ) -> Result<Vec<EfficiencyAnalysis>> {
        Ok(vec![])
    }

    async fn get_resource_hogs(&self, _query: &AnalyticsQuery) -> Result<Vec<ResourceHog>> {
        Ok(vec![])
    }

    async fn get_cost_optimization(&self, _query: &AnalyticsQuery) -> Result<CostOptimization> {
        unimplemented!()
    }

    async fn optimize_storage(&self) -> Result<()> {
        Ok(())
    }

    async fn vacuum_storage(&self) -> Result<()> {
        Ok(())
    }

    async fn get_storage_size(&self) -> Result<u64> {
        Ok(0)
    }
}

#[tokio::test]
async fn test_otlp_backpressure_returns_429_and_resource_exhausted() -> Result<()> {
    let entered = Arc::new(Notify::new());
    let (release_tx, released_rx) = tokio::sync::watch::channel(false);
    let provider: HistoryProvider = Arc::new(BlockingBackend {
        entered: entered.clone(),
        released_rx,
    });

    let config = OtlpConfig {
        enabled: true,
        grpc_port: Some(0),
        http_enabled: true,
        max_queue_batches: 1,
        batch_size: 1,
        flush_interval_ms: 60_000,
        auth_token: None,
    };

    let harness = TestHarness::start_with_provider(TempDir::new()?, provider, config).await?;
    let http = reqwest::Client::new();
    let mut trace_client = TraceServiceClient::connect(harness.grpc_endpoint.clone()).await?;

    let sample_req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![1; 16],
                    span_id: vec![1; 8],
                    name: "Scan".to_string(),
                    start_time_unix_nano: 1_700_000_000_000_000_000,
                    end_time_unix_nano: 1_700_000_000_010_000_000,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };

    // First batch enters `insert_otel_batch` and blocks inside the processor
    let wait_entered = entered.notified();
    trace_client.export(sample_req.clone()).await?;
    wait_entered.await;

    // Second batch fills the capacity=1 channel
    trace_client.export(sample_req.clone()).await?;

    // Third batch over gRPC must fail with RESOURCE_EXHAUSTED
    let grpc_err = trace_client.export(sample_req.clone()).await.unwrap_err();
    assert_eq!(grpc_err.code(), tonic::Code::ResourceExhausted);

    // Over HTTP must return 429 Too Many Requests
    let http_resp = http
        .post(format!("{}/v1/traces", harness.http_base_url))
        .header("Content-Type", "application/x-protobuf")
        .body(sample_req.encode_to_vec())
        .send()
        .await?;
    assert_eq!(http_resp.status(), 429);

    let _ = release_tx.send(true);
    harness.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_otlp_bearer_auth_and_restart_id_continuity_and_redaction() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let db_path = temp_dir
        .path()
        .join("restart_events.db")
        .to_string_lossy()
        .to_string();

    // --- Run #1 with bearer auth enabled ---
    let auth_cfg = OtlpConfig {
        auth_token: Some("super-secret-ingest-token".to_string()),
        ..OtlpConfig::default()
    };
    assert!(
        !format!("{:?}", auth_cfg).contains("super-secret-ingest-token"),
        "Debug impl of OtlpConfig must redact auth_token"
    );

    let provider1 = StorageBackendFactory::create_backend(StorageConfig::DuckDB {
        database_path: db_path.clone(),
        num_workers: 2,
        batch_size: 100,
    })
    .await?;

    let handle1 = start_otlp_processor(provider1.clone(), &auth_cfg);
    let ingestor1 = handle1.ingestor();
    let (grpc_addr1, grpc_shutdown1, _) =
        spawn_otlp_grpc_server("127.0.0.1:0".parse()?, ingestor1.clone()).await?;
    let app1 = create_app_with_otlp(provider1.clone(), Some(ingestor1)).await?;
    let listener1 = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let http_url1 = format!("http://{}", listener1.local_addr()?);
    let http_task1 = tokio::spawn(async move {
        let _ = axum::serve(listener1, app1).await;
    });

    let http = reqwest::Client::new();
    let mut grpc_trace = TraceServiceClient::connect(format!("http://{}", grpc_addr1)).await?;

    let span_req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![0x01; 16],
                    span_id: vec![0x02; 8],
                    name: "ScanExec".to_string(),
                    start_time_unix_nano: 1_764_765_000_000_000_000,
                    end_time_unix_nano: 1_764_765_000_050_000_000,
                    attributes: vec![
                        kv_str("session.id", "run-1"),
                        kv_int("execution.job.id", 1),
                        kv_int("execution.partition", 0),
                        kv_str("s3.secret_access_key", "DO_NOT_LEAK_ME"),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };

    // Unauthenticated gRPC must be rejected with UNAUTHENTICATED
    let unauth_grpc = grpc_trace.export(span_req.clone()).await.unwrap_err();
    assert_eq!(unauth_grpc.code(), tonic::Code::Unauthenticated);

    // Unauthenticated HTTP must be rejected with 401
    let unauth_http = http
        .post(format!("{}/v1/traces", http_url1))
        .header("Content-Type", "application/x-protobuf")
        .body(span_req.encode_to_vec())
        .send()
        .await?;
    assert_eq!(unauth_http.status(), 401);

    // Authenticated gRPC succeeds
    let mut authed_req = tonic::Request::new(span_req.clone());
    authed_req.metadata_mut().insert(
        "authorization",
        "Bearer super-secret-ingest-token".parse().unwrap(),
    );
    grpc_trace.export(authed_req).await?;
    handle1.ingestor().flush().await?;

    // Verify redaction via API and limit clamping
    let spans: Vec<Value> = http
        .get(format!(
            "{}/api/v1/applications/sail-run-1/otel/spans?limit=999999999",
            http_url1
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0]["attributes"]["s3.secret_access_key"], "[REDACTED]");

    http_task1.abort();
    let _ = grpc_shutdown1.send(());
    handle1.shutdown().await;
    drop(provider1);

    // --- Run #2 reopening the SAME DuckDB file (verifies no PRIMARY KEY collision!) ---
    let provider2 = StorageBackendFactory::create_backend(StorageConfig::DuckDB {
        database_path: db_path,
        num_workers: 2,
        batch_size: 100,
    })
    .await?;
    let handle2 = start_otlp_processor(provider2.clone(), &OtlpConfig::default());
    let ingestor2 = handle2.ingestor();
    let app2 = create_app_with_otlp(provider2.clone(), Some(ingestor2.clone())).await?;
    let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let http_url2 = format!("http://{}", listener2.local_addr()?);
    let http_task2 = tokio::spawn(async move {
        let _ = axum::serve(listener2, app2).await;
    });

    let span_req2 = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![0x03; 16],
                    span_id: vec![0x04; 8],
                    name: "FilterExec".to_string(),
                    start_time_unix_nano: 1_764_765_010_000_000_000,
                    end_time_unix_nano: 1_764_765_010_080_000_000,
                    attributes: vec![
                        kv_str("session.id", "run-2"),
                        kv_int("execution.job.id", 1),
                        kv_int("execution.partition", 0),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };

    let resp2 = http
        .post(format!("{}/v1/traces", http_url2))
        .header("Content-Type", "application/x-protobuf")
        .body(span_req2.encode_to_vec())
        .send()
        .await?;
    assert_eq!(resp2.status(), 200);
    ingestor2.flush().await?;

    let apps: Vec<ApplicationInfo> = http
        .get(format!("{}/api/v1/applications", http_url2))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        apps.len(),
        2,
        "Both run-1 and run-2 must exist without PK collision"
    );

    http_task2.abort();
    handle2.shutdown().await;
    Ok(())
}
