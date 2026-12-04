use std::collections::{BTreeMap, HashSet, VecDeque};
use std::hash::Hash;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use chrono::{DateTime, TimeZone, Utc};
use flate2::read::GzDecoder;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
    LogsService, LogsServiceServer,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::{
    MetricsService, MetricsServiceServer,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::{metric, number_data_point, NumberDataPoint};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::SpanKind;
use opentelemetry_proto::tonic::trace::v1::status::StatusCode as OtelStatusCode;
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};
use tonic::codec::CompressionEncoding;
use tracing::{debug, error, info, warn};

use crate::config::OtlpConfig;
use crate::storage::{HistoryProvider, SparkEvent};

const SAIL_SYSTEM_EVENT_NAME: &str = "sail.system";
const MAX_COMPRESSED_BODY_BYTES: usize = 16 * 1024 * 1024;
const MAX_DECOMPRESSED_BODY_BYTES: u64 = 64 * 1024 * 1024;
const MAX_TRACKED_SESSIONS: usize = 10_000;
const MAX_TRACKED_JOBS: usize = 50_000;
const MAX_INFLIGHT_TASKS: usize = 50_000;
const REDACTED: &str = "[REDACTED]";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OtelSpanRow {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub app_id: String,
    pub name: String,
    pub kind: String,
    pub start_time: String,
    pub end_time: String,
    pub duration_ms: i64,
    pub status_code: String,
    pub status_message: Option<String>,
    pub job_id: Option<i64>,
    pub stage_id: Option<i64>,
    pub partition_id: Option<i64>,
    pub attributes_json: String,
    pub resource_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OtelMetricRow {
    pub timestamp: String,
    pub start_timestamp: Option<String>,
    pub app_id: String,
    pub name: String,
    pub unit: Option<String>,
    pub metric_type: String,
    pub value_double: Option<f64>,
    pub value_int: Option<i64>,
    pub job_id: Option<i64>,
    pub stage_id: Option<i64>,
    pub partition_id: Option<i64>,
    pub operator_id: Option<i64>,
    pub operator_name: Option<String>,
    pub attributes_json: String,
    pub resource_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OtelLogRow {
    pub timestamp: String,
    pub app_id: String,
    pub severity_text: String,
    pub event_name: Option<String>,
    pub body: Option<String>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub attributes_json: String,
    pub resource_json: String,
}

#[derive(Debug, Clone, Default)]
pub struct OtelWriteBatch {
    pub spans: Vec<OtelSpanRow>,
    pub metrics: Vec<OtelMetricRow>,
    pub logs: Vec<OtelLogRow>,
    pub spark_events: Vec<SparkEvent>,
}

impl OtelWriteBatch {
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
            && self.metrics.is_empty()
            && self.logs.is_empty()
            && self.spark_events.is_empty()
    }

    pub fn row_count(&self) -> usize {
        self.spans.len() + self.metrics.len() + self.logs.len() + self.spark_events.len()
    }

    pub fn append(&mut self, mut other: Self) {
        self.spans.append(&mut other.spans);
        self.metrics.append(&mut other.metrics);
        self.logs.append(&mut other.logs);
        self.spark_events.append(&mut other.spark_events);
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct OtelSpanQuery {
    #[serde(rename = "jobId")]
    pub job_id: Option<i64>,
    #[serde(rename = "stageId")]
    pub stage_id: Option<i64>,
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct OtelMetricQuery {
    pub name: Option<String>,
    #[serde(rename = "jobId")]
    pub job_id: Option<i64>,
    #[serde(rename = "operatorName")]
    pub operator_name: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct OtelLogQuery {
    #[serde(rename = "eventName")]
    pub event_name: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Debug, thiserror::Error)]
pub enum OtlpIngestError {
    #[error("OTLP ingest queue is full")]
    QueueFull,
    #[error("OTLP processor is shut down")]
    Closed,
}

enum ProcessorCommand {
    Traces(ExportTraceServiceRequest),
    Metrics(ExportMetricsServiceRequest),
    Logs(ExportLogsServiceRequest),
    Flush(oneshot::Sender<Result<()>>),
    Shutdown(oneshot::Sender<()>),
}

#[derive(Clone)]
pub struct OtlpIngestor {
    tx: mpsc::Sender<ProcessorCommand>,
    auth_token: Option<Arc<str>>,
}

impl OtlpIngestor {
    pub fn check_bearer_auth(&self, auth_header: Option<&str>) -> bool {
        let Some(ref expected) = self.auth_token else {
            return true;
        };
        let Some(raw) = auth_header else {
            return false;
        };
        let provided = raw
            .strip_prefix("Bearer ")
            .or_else(|| raw.strip_prefix("bearer "))
            .map(str::trim);
        match provided {
            Some(tok) => constant_time_eq(tok.as_bytes(), expected.as_bytes()),
            None => false,
        }
    }

    pub fn ingest_traces(&self, request: ExportTraceServiceRequest) -> Result<(), OtlpIngestError> {
        self.enqueue(ProcessorCommand::Traces(request))
    }

    pub fn ingest_metrics(
        &self,
        request: ExportMetricsServiceRequest,
    ) -> Result<(), OtlpIngestError> {
        self.enqueue(ProcessorCommand::Metrics(request))
    }

    pub fn ingest_logs(&self, request: ExportLogsServiceRequest) -> Result<(), OtlpIngestError> {
        self.enqueue(ProcessorCommand::Logs(request))
    }

    pub async fn flush(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(ProcessorCommand::Flush(tx))
            .await
            .map_err(|_| anyhow!("OTLP processor is shut down"))?;
        rx.await
            .map_err(|_| anyhow!("OTLP processor dropped flush response"))?
    }

    fn enqueue(&self, cmd: ProcessorCommand) -> Result<(), OtlpIngestError> {
        match self.tx.try_send(cmd) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(OtlpIngestError::QueueFull),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(OtlpIngestError::Closed),
        }
    }
}

pub struct OtlpProcessorHandle {
    ingestor: OtlpIngestor,
    join_handle: tokio::task::JoinHandle<()>,
}

impl OtlpProcessorHandle {
    pub fn ingestor(&self) -> OtlpIngestor {
        self.ingestor.clone()
    }

    pub async fn shutdown(self) {
        let (tx, rx) = oneshot::channel();
        if self
            .ingestor
            .tx
            .send(ProcessorCommand::Shutdown(tx))
            .await
            .is_ok()
        {
            let _ = rx.await;
        }
        let _ = self.join_handle.await;
    }
}

pub fn start_otlp_processor(provider: HistoryProvider, config: &OtlpConfig) -> OtlpProcessorHandle {
    let capacity = config.max_queue_batches.max(1);
    let batch_size = config.batch_size.max(1);
    let flush_interval = Duration::from_millis(config.flush_interval_ms.max(10));
    let (tx, rx) = mpsc::channel(capacity);
    let auth_token = config
        .auth_token
        .as_deref()
        .filter(|t| !t.is_empty())
        .map(Arc::<str>::from);

    let join_handle = tokio::spawn(run_processor_loop(provider, rx, batch_size, flush_interval));

    OtlpProcessorHandle {
        ingestor: OtlpIngestor { tx, auth_token },
        join_handle,
    }
}

async fn run_processor_loop(
    provider: HistoryProvider,
    mut rx: mpsc::Receiver<ProcessorCommand>,
    batch_size: usize,
    flush_interval: Duration,
) {
    let mut projector = SailProjector::new();
    let mut pending = OtelWriteBatch::default();
    let mut ticker = tokio::time::interval(flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            maybe_cmd = rx.recv() => {
                match maybe_cmd {
                    Some(ProcessorCommand::Traces(req)) => {
                        pending.append(projector.process_traces(&req));
                        if pending.row_count() >= batch_size {
                            if let Err(e) = flush_pending(&provider, &mut pending).await {
                                error!("Failed to flush OTLP trace batch: {}", e);
                            }
                        }
                    }
                    Some(ProcessorCommand::Metrics(req)) => {
                        pending.append(projector.process_metrics(&req));
                        if pending.row_count() >= batch_size {
                            if let Err(e) = flush_pending(&provider, &mut pending).await {
                                error!("Failed to flush OTLP metric batch: {}", e);
                            }
                        }
                    }
                    Some(ProcessorCommand::Logs(req)) => {
                        pending.append(projector.process_logs(&req));
                        if pending.row_count() >= batch_size {
                            if let Err(e) = flush_pending(&provider, &mut pending).await {
                                error!("Failed to flush OTLP log batch: {}", e);
                            }
                        }
                    }
                    Some(ProcessorCommand::Flush(reply)) => {
                        let res = flush_pending(&provider, &mut pending).await;
                        let _ = reply.send(res);
                    }
                    Some(ProcessorCommand::Shutdown(reply)) => {
                        if let Err(e) = flush_pending(&provider, &mut pending).await {
                            error!("Failed to flush OTLP batch on shutdown: {}", e);
                        }
                        let _ = reply.send(());
                        break;
                    }
                    None => {
                        if let Err(e) = flush_pending(&provider, &mut pending).await {
                            error!("Failed to flush final OTLP batch: {}", e);
                        }
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                if !pending.is_empty() {
                    if let Err(e) = flush_pending(&provider, &mut pending).await {
                        error!("Periodic OTLP flush failed: {}", e);
                    }
                }
            }
        }
    }
}

async fn flush_pending(provider: &HistoryProvider, pending: &mut OtelWriteBatch) -> Result<()> {
    if pending.is_empty() {
        return Ok(());
    }
    let batch = std::mem::take(pending);
    debug!(
        "Flushing OTLP batch: spans={}, metrics={}, logs={}, spark_events={}",
        batch.spans.len(),
        batch.metrics.len(),
        batch.logs.len(),
        batch.spark_events.len()
    );
    provider.insert_otel_batch(batch).await
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum SailSystemEvent {
    OptionCreated {
        key: String,
        value: String,
    },
    OptionUpdated {
        key: String,
        value: String,
    },
    SessionCreated {
        session_id: String,
        #[serde(default)]
        client_session_id: String,
        #[serde(default)]
        user_id: String,
        status: String,
        created_at: DateTime<Utc>,
    },
    SessionUpdated {
        session_id: String,
        status: String,
        updated_at: DateTime<Utc>,
    },
    JobCreated {
        session_id: String,
        job_id: u64,
        status: String,
        created_at: DateTime<Utc>,
    },
    JobUpdated {
        session_id: String,
        job_id: u64,
        status: String,
        updated_at: DateTime<Utc>,
    },
    StageCreated {
        session_id: String,
        job_id: u64,
        stage: u64,
        partitions: u64,
        #[serde(default)]
        placement: String,
        status: String,
        created_at: DateTime<Utc>,
    },
    StageUpdated {
        session_id: String,
        job_id: u64,
        stage: u64,
        status: String,
        updated_at: DateTime<Utc>,
    },
    TaskCreated {
        session_id: String,
        job_id: u64,
        stage: u64,
        partition: u64,
        attempt: u64,
        status: String,
        created_at: DateTime<Utc>,
    },
    TaskUpdated {
        session_id: String,
        job_id: u64,
        stage: u64,
        partition: u64,
        attempt: u64,
        status: String,
        updated_at: DateTime<Utc>,
    },
    WorkerCreated {
        session_id: String,
        worker_id: u64,
        host: Option<String>,
        port: Option<u16>,
        status: String,
        created_at: DateTime<Utc>,
    },
    WorkerUpdated {
        session_id: String,
        worker_id: u64,
        status: String,
        updated_at: DateTime<Utc>,
    },
    StageResized {
        session_id: String,
        job_id: u64,
        stage: u64,
        partitions: u64,
    },
}

struct BoundedSet<T> {
    set: HashSet<T>,
    order: VecDeque<T>,
    capacity: usize,
}

impl<T: Eq + Hash + Clone> BoundedSet<T> {
    fn new(capacity: usize) -> Self {
        Self {
            set: HashSet::new(),
            order: VecDeque::new(),
            capacity: capacity.max(1),
        }
    }

    fn contains(&self, item: &T) -> bool {
        self.set.contains(item)
    }

    fn insert(&mut self, item: T) -> bool {
        if self.set.contains(&item) {
            return false;
        }
        if self.set.len() >= self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
        self.order.push_back(item.clone());
        self.set.insert(item)
    }
}

pub struct SailProjector {
    seen_app_starts: BoundedSet<String>,
    system_task_jobs: BoundedSet<(String, Option<i64>)>,
    task_start_times: BTreeMap<(String, u64, u64, u64, u64), DateTime<Utc>>,
    max_inflight_tasks: usize,
}

impl Default for SailProjector {
    fn default() -> Self {
        Self::new()
    }
}

impl SailProjector {
    pub fn new() -> Self {
        Self::with_capacities(MAX_TRACKED_SESSIONS, MAX_TRACKED_JOBS, MAX_INFLIGHT_TASKS)
    }

    pub fn with_capacities(
        max_sessions: usize,
        max_jobs: usize,
        max_inflight_tasks: usize,
    ) -> Self {
        Self {
            seen_app_starts: BoundedSet::new(max_sessions),
            system_task_jobs: BoundedSet::new(max_jobs),
            task_start_times: BTreeMap::new(),
            max_inflight_tasks: max_inflight_tasks.max(1),
        }
    }

    pub fn process_logs(&mut self, req: &ExportLogsServiceRequest) -> OtelWriteBatch {
        let mut batch = OtelWriteBatch::default();

        for resource_logs in &req.resource_logs {
            let resource_map = extract_resource_map(resource_logs.resource.as_ref());
            let resource_json =
                serde_json::to_string(&resource_map).unwrap_or_else(|_| "{}".into());

            for scope_logs in &resource_logs.scope_logs {
                for record in &scope_logs.log_records {
                    let attr_map = kv_slice_to_map(&record.attributes);
                    let attributes_json =
                        serde_json::to_string(&attr_map).unwrap_or_else(|_| "{}".into());
                    let raw_body_str = record.body.as_ref().and_then(any_value_to_raw_string);
                    let event_name = non_empty(&record.event_name);

                    let parsed_system_event =
                        if event_name.as_deref() == Some(SAIL_SYSTEM_EVENT_NAME) {
                            match raw_body_str.as_deref() {
                                Some(raw_body) => {
                                    match serde_json::from_str::<SailSystemEvent>(raw_body) {
                                        Ok(ev) => Some(ev),
                                        Err(e) => {
                                            warn!("Malformed sail.system event body: {}", e);
                                            None
                                        }
                                    }
                                }
                                None => None,
                            }
                        } else {
                            None
                        };

                    let sanitized_body = raw_body_str.as_deref().map(sanitize_log_body);

                    let app_id = parsed_system_event
                        .as_ref()
                        .and_then(system_event_session_id)
                        .map(format_sail_app_id)
                        .unwrap_or_else(|| resolve_app_id(&attr_map, &resource_map));

                    let ts_nanos = if record.time_unix_nano > 0 {
                        record.time_unix_nano
                    } else {
                        record.observed_time_unix_nano
                    };
                    let ts_dt = nanos_to_datetime(ts_nanos);

                    batch.logs.push(OtelLogRow {
                        timestamp: ts_dt.to_rfc3339(),
                        app_id: app_id.clone(),
                        severity_text: if record.severity_text.is_empty() {
                            "INFO".to_string()
                        } else {
                            record.severity_text.clone()
                        },
                        event_name,
                        body: sanitized_body,
                        trace_id: non_empty_hex(&record.trace_id),
                        span_id: non_empty_hex(&record.span_id),
                        attributes_json,
                        resource_json: resource_json.clone(),
                    });

                    if let Some(sys_ev) = parsed_system_event {
                        if let Some(spark_ev) = self.map_system_event(sys_ev, &app_id, ts_dt) {
                            batch.spark_events.push(spark_ev);
                        }
                    }
                }
            }
        }

        batch
    }

    pub fn process_traces(&mut self, req: &ExportTraceServiceRequest) -> OtelWriteBatch {
        let mut batch = OtelWriteBatch::default();

        for resource_spans in &req.resource_spans {
            let resource_map = extract_resource_map(resource_spans.resource.as_ref());
            let resource_json =
                serde_json::to_string(&resource_map).unwrap_or_else(|_| "{}".into());

            // Collect span IDs that carry execution.partition in this resource batch
            // so we only synthesize fallback TaskEnd events from the topmost partition span
            // rather than every nested DataFusion operator span.
            let mut partition_span_ids = HashSet::new();
            for scope_spans in &resource_spans.scope_spans {
                for span in &scope_spans.spans {
                    if has_attribute(&span.attributes, "execution.partition")
                        && !span.span_id.is_empty()
                    {
                        partition_span_ids.insert(span.span_id.clone());
                    }
                }
            }

            for scope_spans in &resource_spans.scope_spans {
                for span in &scope_spans.spans {
                    let attr_map = kv_slice_to_map(&span.attributes);
                    let attributes_json =
                        serde_json::to_string(&attr_map).unwrap_or_else(|_| "{}".into());
                    let app_id = resolve_app_id(&attr_map, &resource_map);

                    let start_dt = nanos_to_datetime(span.start_time_unix_nano);
                    let end_nanos = span.end_time_unix_nano.max(span.start_time_unix_nano);
                    let end_dt = nanos_to_datetime(end_nanos);
                    let duration_ms =
                        ((end_nanos.saturating_sub(span.start_time_unix_nano)) / 1_000_000) as i64;

                    let job_id = extract_i64_attr(&attr_map, "execution.job.id");
                    let stage_id = extract_i64_attr(&attr_map, "execution.stage");
                    let partition_id = extract_i64_attr(&attr_map, "execution.partition");

                    let (status_code, status_message) = match &span.status {
                        Some(s) => {
                            let code = OtelStatusCode::try_from(s.code)
                                .unwrap_or(OtelStatusCode::Unset)
                                .as_str_name()
                                .to_string();
                            let msg = non_empty(&s.message);
                            (code, msg)
                        }
                        None => ("STATUS_CODE_UNSET".to_string(), None),
                    };

                    let kind = SpanKind::try_from(span.kind)
                        .unwrap_or(SpanKind::Unspecified)
                        .as_str_name()
                        .to_string();

                    if self.ensure_synthetic_app_start(&app_id, start_dt, &resource_map) {
                        batch.spark_events.push(self.build_synthetic_app_start(
                            &app_id,
                            start_dt,
                            &resource_map,
                        ));
                    }

                    let is_root_partition_span = partition_id.is_some()
                        && (span.parent_span_id.is_empty()
                            || !partition_span_ids.contains(&span.parent_span_id));

                    if is_root_partition_span
                        && !self.system_task_jobs.contains(&(app_id.clone(), job_id))
                    {
                        let task_id = partition_id.unwrap_or(0);
                        let stage = stage_id.unwrap_or(0);
                        let failed = status_code == "STATUS_CODE_ERROR";
                        let raw_data = json!({
                            "Event": "SparkListenerTaskEnd",
                            "Engine": "sail",
                            "Timestamp": end_dt.timestamp_millis(),
                            "Stage ID": stage,
                            "Job ID": job_id,
                            "Task Info": {
                                "Task ID": task_id,
                                "Stage ID": stage,
                                "Executor ID": "driver",
                                "Host": "localhost",
                                "Failed": failed,
                            },
                            "Task End Reason": {
                                "Reason": if failed { "ExceptionFailure" } else { "Success" }
                            },
                            "Task Metrics": {
                                "Executor Run Time": duration_ms,
                            },
                            "Sail Operator": span.name,
                        });
                        batch.spark_events.push(SparkEvent {
                            id: 0,
                            app_id: app_id.clone(),
                            event_type: "SparkListenerTaskEnd".to_string(),
                            timestamp: end_dt.to_rfc3339(),
                            raw_data,
                            job_id,
                            stage_id: Some(stage),
                            task_id: Some(task_id),
                            duration_ms: Some(duration_ms),
                        });
                    }

                    batch.spans.push(OtelSpanRow {
                        trace_id: hex::encode(&span.trace_id),
                        span_id: hex::encode(&span.span_id),
                        parent_span_id: non_empty_hex(&span.parent_span_id),
                        app_id,
                        name: span.name.clone(),
                        kind,
                        start_time: start_dt.to_rfc3339(),
                        end_time: end_dt.to_rfc3339(),
                        duration_ms,
                        status_code,
                        status_message,
                        job_id,
                        stage_id,
                        partition_id,
                        attributes_json,
                        resource_json: resource_json.clone(),
                    });
                }
            }
        }

        batch
    }

    pub fn process_metrics(&mut self, req: &ExportMetricsServiceRequest) -> OtelWriteBatch {
        let mut batch = OtelWriteBatch::default();

        for resource_metrics in &req.resource_metrics {
            let resource_map = extract_resource_map(resource_metrics.resource.as_ref());
            let resource_json =
                serde_json::to_string(&resource_map).unwrap_or_else(|_| "{}".into());

            for scope_metrics in &resource_metrics.scope_metrics {
                for m in &scope_metrics.metrics {
                    let unit = non_empty(&m.unit);
                    let Some(data) = &m.data else {
                        continue;
                    };

                    match data {
                        metric::Data::Gauge(gauge) => {
                            for dp in &gauge.data_points {
                                let row = self.convert_number_dp(
                                    &m.name,
                                    unit.clone(),
                                    "gauge",
                                    dp,
                                    &resource_map,
                                    &resource_json,
                                    &mut batch.spark_events,
                                );
                                batch.metrics.push(row);
                            }
                        }
                        metric::Data::Sum(sum) => {
                            let metric_type = if sum.is_monotonic {
                                "counter"
                            } else {
                                "up_down_counter"
                            };
                            for dp in &sum.data_points {
                                let row = self.convert_number_dp(
                                    &m.name,
                                    unit.clone(),
                                    metric_type,
                                    dp,
                                    &resource_map,
                                    &resource_json,
                                    &mut batch.spark_events,
                                );
                                batch.metrics.push(row);
                            }
                        }
                        metric::Data::Histogram(hist) => {
                            for dp in &hist.data_points {
                                let attr_map = kv_slice_to_map(&dp.attributes);
                                let attributes_json = serde_json::to_string(&attr_map)
                                    .unwrap_or_else(|_| "{}".into());
                                let app_id = resolve_app_id(&attr_map, &resource_map);
                                let ts_dt = nanos_to_datetime(dp.time_unix_nano);
                                let start_ts = (dp.start_time_unix_nano > 0).then(|| {
                                    nanos_to_datetime(dp.start_time_unix_nano).to_rfc3339()
                                });

                                if self.ensure_synthetic_app_start(&app_id, ts_dt, &resource_map) {
                                    batch.spark_events.push(self.build_synthetic_app_start(
                                        &app_id,
                                        ts_dt,
                                        &resource_map,
                                    ));
                                }

                                batch.metrics.push(OtelMetricRow {
                                    timestamp: ts_dt.to_rfc3339(),
                                    start_timestamp: start_ts,
                                    app_id,
                                    name: m.name.clone(),
                                    unit: unit.clone(),
                                    metric_type: "histogram".to_string(),
                                    value_double: dp.sum,
                                    value_int: i64::try_from(dp.count).ok(),
                                    job_id: extract_i64_attr(&attr_map, "execution.job.id"),
                                    stage_id: extract_i64_attr(&attr_map, "execution.stage"),
                                    partition_id: extract_i64_attr(
                                        &attr_map,
                                        "execution.partition",
                                    ),
                                    operator_id: extract_i64_attr(
                                        &attr_map,
                                        "execution.operator.id",
                                    ),
                                    operator_name: extract_str_attr(
                                        &attr_map,
                                        "execution.operator.name",
                                    ),
                                    attributes_json,
                                    resource_json: resource_json.clone(),
                                });
                            }
                        }
                        metric::Data::ExponentialHistogram(_) | metric::Data::Summary(_) => {}
                    }
                }
            }
        }

        batch
    }

    #[allow(clippy::too_many_arguments)]
    fn convert_number_dp(
        &mut self,
        name: &str,
        unit: Option<String>,
        metric_type: &str,
        dp: &NumberDataPoint,
        resource_map: &BTreeMap<String, Value>,
        resource_json: &str,
        spark_events: &mut Vec<SparkEvent>,
    ) -> OtelMetricRow {
        let attr_map = kv_slice_to_map(&dp.attributes);
        let attributes_json = serde_json::to_string(&attr_map).unwrap_or_else(|_| "{}".into());
        let app_id = resolve_app_id(&attr_map, resource_map);
        let ts_dt = nanos_to_datetime(dp.time_unix_nano);
        let start_ts = (dp.start_time_unix_nano > 0)
            .then(|| nanos_to_datetime(dp.start_time_unix_nano).to_rfc3339());

        if self.ensure_synthetic_app_start(&app_id, ts_dt, resource_map) {
            spark_events.push(self.build_synthetic_app_start(&app_id, ts_dt, resource_map));
        }

        let (value_double, value_int) = match dp.value {
            Some(number_data_point::Value::AsDouble(d)) => (Some(d), None),
            Some(number_data_point::Value::AsInt(i)) => (Some(i as f64), Some(i)),
            None => (None, None),
        };

        OtelMetricRow {
            timestamp: ts_dt.to_rfc3339(),
            start_timestamp: start_ts,
            app_id,
            name: name.to_string(),
            unit,
            metric_type: metric_type.to_string(),
            value_double,
            value_int,
            job_id: extract_i64_attr(&attr_map, "execution.job.id"),
            stage_id: extract_i64_attr(&attr_map, "execution.stage"),
            partition_id: extract_i64_attr(&attr_map, "execution.partition"),
            operator_id: extract_i64_attr(&attr_map, "execution.operator.id"),
            operator_name: extract_str_attr(&attr_map, "execution.operator.name"),
            attributes_json,
            resource_json: resource_json.to_string(),
        }
    }

    fn ensure_synthetic_app_start(
        &mut self,
        app_id: &str,
        _ts: DateTime<Utc>,
        _resource_map: &BTreeMap<String, Value>,
    ) -> bool {
        self.seen_app_starts.insert(app_id.to_string())
    }

    fn build_synthetic_app_start(
        &self,
        app_id: &str,
        ts: DateTime<Utc>,
        resource_map: &BTreeMap<String, Value>,
    ) -> SparkEvent {
        let service_name = extract_str_attr(resource_map, "service.name")
            .unwrap_or_else(|| "Sail Session".to_string());
        let app_name = format!("{} ({})", service_name, app_id);
        let raw_data = json!({
            "Event": "SparkListenerApplicationStart",
            "Engine": "sail",
            "App ID": app_id,
            "App Name": app_name,
            "Timestamp": ts.timestamp_millis(),
            "User": extract_str_attr(resource_map, "user.id").unwrap_or_else(|| "sail".to_string()),
            "Spark Version": extract_str_attr(resource_map, "service.version").unwrap_or_else(|| "sail".to_string()),
        });
        SparkEvent {
            id: 0,
            app_id: app_id.to_string(),
            event_type: "SparkListenerApplicationStart".to_string(),
            timestamp: ts.to_rfc3339(),
            raw_data,
            job_id: None,
            stage_id: None,
            task_id: None,
            duration_ms: None,
        }
    }

    fn map_system_event(
        &mut self,
        ev: SailSystemEvent,
        app_id: &str,
        fallback_ts: DateTime<Utc>,
    ) -> Option<SparkEvent> {
        match ev {
            SailSystemEvent::SessionCreated {
                session_id,
                client_session_id,
                user_id,
                status,
                created_at,
            } => {
                self.seen_app_starts.insert(app_id.to_string());
                let user = if user_id.is_empty() {
                    "sail".to_string()
                } else {
                    user_id
                };
                let app_name = if client_session_id.is_empty() {
                    format!("Sail Session {}", session_id)
                } else {
                    format!("Sail Session {} ({})", session_id, client_session_id)
                };
                let raw_data = json!({
                    "Event": "SparkListenerApplicationStart",
                    "Engine": "sail",
                    "App ID": app_id,
                    "App Name": app_name,
                    "Timestamp": created_at.timestamp_millis(),
                    "User": user,
                    "Status": status,
                    "Spark Version": "sail",
                });
                Some(SparkEvent {
                    id: 0,
                    app_id: app_id.to_string(),
                    event_type: "SparkListenerApplicationStart".to_string(),
                    timestamp: created_at.to_rfc3339(),
                    raw_data,
                    job_id: None,
                    stage_id: None,
                    task_id: None,
                    duration_ms: None,
                })
            }
            SailSystemEvent::SessionUpdated {
                status, updated_at, ..
            } if status == "DELETED" => {
                self.task_start_times
                    .retain(|(tracked_app, _, _, _, _), _| tracked_app != app_id);
                let raw_data = json!({
                    "Event": "SparkListenerApplicationEnd",
                    "Engine": "sail",
                    "App ID": app_id,
                    "Timestamp": updated_at.timestamp_millis(),
                });
                Some(SparkEvent {
                    id: 0,
                    app_id: app_id.to_string(),
                    event_type: "SparkListenerApplicationEnd".to_string(),
                    timestamp: updated_at.to_rfc3339(),
                    raw_data,
                    job_id: None,
                    stage_id: None,
                    task_id: None,
                    duration_ms: None,
                })
            }
            SailSystemEvent::JobCreated {
                job_id,
                status,
                created_at,
                ..
            } => {
                self.seen_app_starts.insert(app_id.to_string());
                let jid = i64::try_from(job_id).unwrap_or(i64::MAX);
                let raw_data = json!({
                    "Event": "SparkListenerJobStart",
                    "Engine": "sail",
                    "Job ID": jid,
                    "Submission Time": created_at.timestamp_millis(),
                    "Timestamp": created_at.timestamp_millis(),
                    "Status": status,
                });
                Some(SparkEvent {
                    id: 0,
                    app_id: app_id.to_string(),
                    event_type: "SparkListenerJobStart".to_string(),
                    timestamp: created_at.to_rfc3339(),
                    raw_data,
                    job_id: Some(jid),
                    stage_id: None,
                    task_id: None,
                    duration_ms: None,
                })
            }
            SailSystemEvent::JobUpdated {
                job_id,
                status,
                updated_at,
                ..
            } if matches!(status.as_str(), "SUCCEEDED" | "FAILED" | "CANCELED") => {
                let jid = i64::try_from(job_id).unwrap_or(i64::MAX);
                let job_result = if status == "SUCCEEDED" {
                    "JobSucceeded"
                } else {
                    "JobFailed"
                };
                let raw_data = json!({
                    "Event": "SparkListenerJobEnd",
                    "Engine": "sail",
                    "Job ID": jid,
                    "Completion Time": updated_at.timestamp_millis(),
                    "Timestamp": updated_at.timestamp_millis(),
                    "Status": status,
                    "Job Result": { "Result": job_result },
                });
                Some(SparkEvent {
                    id: 0,
                    app_id: app_id.to_string(),
                    event_type: "SparkListenerJobEnd".to_string(),
                    timestamp: updated_at.to_rfc3339(),
                    raw_data,
                    job_id: Some(jid),
                    stage_id: None,
                    task_id: None,
                    duration_ms: None,
                })
            }
            SailSystemEvent::StageCreated {
                job_id,
                stage,
                partitions,
                placement,
                status,
                created_at,
                ..
            } => {
                let jid = i64::try_from(job_id).unwrap_or(i64::MAX);
                let sid = i64::try_from(stage).unwrap_or(i64::MAX);
                let raw_data = json!({
                    "Event": "SparkListenerStageSubmitted",
                    "Engine": "sail",
                    "Job ID": jid,
                    "Stage ID": sid,
                    "Timestamp": created_at.timestamp_millis(),
                    "Stage Info": {
                        "Stage ID": sid,
                        "Stage Attempt ID": 0,
                        "Stage Name": format!("Stage {} ({})", stage, placement),
                        "Number of Tasks": partitions,
                        "Submission Time": created_at.timestamp_millis(),
                        "Status": status,
                    }
                });
                Some(SparkEvent {
                    id: 0,
                    app_id: app_id.to_string(),
                    event_type: "SparkListenerStageSubmitted".to_string(),
                    timestamp: created_at.to_rfc3339(),
                    raw_data,
                    job_id: Some(jid),
                    stage_id: Some(sid),
                    task_id: None,
                    duration_ms: None,
                })
            }
            SailSystemEvent::StageUpdated {
                job_id,
                stage,
                status,
                updated_at,
                ..
            } if status == "INACTIVE" => {
                let jid = i64::try_from(job_id).unwrap_or(i64::MAX);
                let sid = i64::try_from(stage).unwrap_or(i64::MAX);
                let raw_data = json!({
                    "Event": "SparkListenerStageCompleted",
                    "Engine": "sail",
                    "Job ID": jid,
                    "Stage ID": sid,
                    "Timestamp": updated_at.timestamp_millis(),
                    "Stage Info": {
                        "Stage ID": sid,
                        "Stage Attempt ID": 0,
                        "Completion Time": updated_at.timestamp_millis(),
                        "Status": status,
                    }
                });
                Some(SparkEvent {
                    id: 0,
                    app_id: app_id.to_string(),
                    event_type: "SparkListenerStageCompleted".to_string(),
                    timestamp: updated_at.to_rfc3339(),
                    raw_data,
                    job_id: Some(jid),
                    stage_id: Some(sid),
                    task_id: None,
                    duration_ms: None,
                })
            }
            SailSystemEvent::TaskCreated {
                job_id,
                stage,
                partition,
                attempt,
                status,
                created_at,
                ..
            } => {
                let jid = i64::try_from(job_id).unwrap_or(i64::MAX);
                let sid = i64::try_from(stage).unwrap_or(i64::MAX);
                let tid = synthesize_task_id(stage, partition, attempt);
                self.system_task_jobs
                    .insert((app_id.to_string(), Some(jid)));
                if self.task_start_times.len() >= self.max_inflight_tasks {
                    self.task_start_times.pop_first();
                }
                self.task_start_times.insert(
                    (app_id.to_string(), job_id, stage, partition, attempt),
                    created_at,
                );
                let raw_data = json!({
                    "Event": "SparkListenerTaskStart",
                    "Engine": "sail",
                    "Job ID": jid,
                    "Stage ID": sid,
                    "Timestamp": created_at.timestamp_millis(),
                    "Task Info": {
                        "Task ID": tid,
                        "Index": partition,
                        "Attempt": attempt,
                        "Stage ID": sid,
                        "Launch Time": created_at.timestamp_millis(),
                        "Executor ID": "sail-worker",
                        "Host": "sail-worker",
                        "Status": status,
                    }
                });
                Some(SparkEvent {
                    id: 0,
                    app_id: app_id.to_string(),
                    event_type: "SparkListenerTaskStart".to_string(),
                    timestamp: created_at.to_rfc3339(),
                    raw_data,
                    job_id: Some(jid),
                    stage_id: Some(sid),
                    task_id: Some(tid),
                    duration_ms: None,
                })
            }
            SailSystemEvent::TaskUpdated {
                job_id,
                stage,
                partition,
                attempt,
                status,
                updated_at,
                ..
            } if matches!(status.as_str(), "SUCCEEDED" | "FAILED" | "CANCELED") => {
                let jid = i64::try_from(job_id).unwrap_or(i64::MAX);
                let sid = i64::try_from(stage).unwrap_or(i64::MAX);
                let tid = synthesize_task_id(stage, partition, attempt);
                self.system_task_jobs
                    .insert((app_id.to_string(), Some(jid)));
                let duration_ms = self
                    .task_start_times
                    .remove(&(app_id.to_string(), job_id, stage, partition, attempt))
                    .map(|start| (updated_at - start).num_milliseconds().max(0))
                    .unwrap_or(0);
                let failed = status != "SUCCEEDED";
                let raw_data = json!({
                    "Event": "SparkListenerTaskEnd",
                    "Engine": "sail",
                    "Job ID": jid,
                    "Stage ID": sid,
                    "Timestamp": updated_at.timestamp_millis(),
                    "Task Info": {
                        "Task ID": tid,
                        "Index": partition,
                        "Attempt": attempt,
                        "Stage ID": sid,
                        "Finish Time": updated_at.timestamp_millis(),
                        "Executor ID": "sail-worker",
                        "Host": "sail-worker",
                        "Failed": failed,
                    },
                    "Task End Reason": {
                        "Reason": if failed { status.as_str() } else { "Success" }
                    },
                    "Task Metrics": {
                        "Executor Run Time": duration_ms,
                    }
                });
                Some(SparkEvent {
                    id: 0,
                    app_id: app_id.to_string(),
                    event_type: "SparkListenerTaskEnd".to_string(),
                    timestamp: updated_at.to_rfc3339(),
                    raw_data,
                    job_id: Some(jid),
                    stage_id: Some(sid),
                    task_id: Some(tid),
                    duration_ms: Some(duration_ms),
                })
            }
            SailSystemEvent::WorkerCreated {
                worker_id,
                host,
                port,
                status,
                created_at,
                ..
            } => {
                let host_str = match (&host, port) {
                    (Some(h), Some(p)) => format!("{}:{}", h, p),
                    (Some(h), None) => h.clone(),
                    _ => format!("worker-{}", worker_id),
                };
                let raw_data = json!({
                    "Event": "SparkListenerExecutorAdded",
                    "Engine": "sail",
                    "Timestamp": created_at.timestamp_millis(),
                    "Executor ID": worker_id.to_string(),
                    "Status": status,
                    "Executor Info": {
                        "Host": host_str,
                        "Total Cores": 1,
                    }
                });
                Some(SparkEvent {
                    id: 0,
                    app_id: app_id.to_string(),
                    event_type: "SparkListenerExecutorAdded".to_string(),
                    timestamp: created_at.to_rfc3339(),
                    raw_data,
                    job_id: None,
                    stage_id: None,
                    task_id: None,
                    duration_ms: None,
                })
            }
            SailSystemEvent::WorkerUpdated {
                worker_id,
                status,
                updated_at,
                ..
            } if matches!(status.as_str(), "COMPLETED" | "FAILED") => {
                let raw_data = json!({
                    "Event": "SparkListenerExecutorRemoved",
                    "Engine": "sail",
                    "Timestamp": updated_at.timestamp_millis(),
                    "Executor ID": worker_id.to_string(),
                    "Removed Reason": status,
                });
                Some(SparkEvent {
                    id: 0,
                    app_id: app_id.to_string(),
                    event_type: "SparkListenerExecutorRemoved".to_string(),
                    timestamp: updated_at.to_rfc3339(),
                    raw_data,
                    job_id: None,
                    stage_id: None,
                    task_id: None,
                    duration_ms: None,
                })
            }
            SailSystemEvent::OptionCreated { key, value }
            | SailSystemEvent::OptionUpdated { key, value } => {
                let _ = (key, value, fallback_ts);
                None
            }
            SailSystemEvent::StageResized {
                job_id,
                stage,
                partitions,
                ..
            } => {
                let _ = (job_id, stage, partitions);
                None
            }
            _ => None,
        }
    }
}

fn synthesize_task_id(stage: u64, partition: u64, attempt: u64) -> i64 {
    let combined = stage
        .saturating_mul(1_000_000)
        .saturating_add(partition.saturating_mul(100))
        .saturating_add(attempt);
    i64::try_from(combined).unwrap_or(i64::MAX)
}

fn system_event_session_id(ev: &SailSystemEvent) -> Option<&str> {
    match ev {
        SailSystemEvent::SessionCreated { session_id, .. }
        | SailSystemEvent::SessionUpdated { session_id, .. }
        | SailSystemEvent::JobCreated { session_id, .. }
        | SailSystemEvent::JobUpdated { session_id, .. }
        | SailSystemEvent::StageCreated { session_id, .. }
        | SailSystemEvent::StageUpdated { session_id, .. }
        | SailSystemEvent::TaskCreated { session_id, .. }
        | SailSystemEvent::TaskUpdated { session_id, .. }
        | SailSystemEvent::WorkerCreated { session_id, .. }
        | SailSystemEvent::WorkerUpdated { session_id, .. }
        | SailSystemEvent::StageResized { session_id, .. } => non_empty_ref(session_id),
        SailSystemEvent::OptionCreated { .. } | SailSystemEvent::OptionUpdated { .. } => None,
    }
}

pub fn format_sail_app_id(raw: &str) -> String {
    if raw.starts_with("sail-") {
        raw.to_string()
    } else {
        format!("sail-{}", raw)
    }
}

fn resolve_app_id(attrs: &BTreeMap<String, Value>, resource: &BTreeMap<String, Value>) -> String {
    if let Some(sid) =
        extract_str_attr(attrs, "session.id").or_else(|| extract_str_attr(resource, "session.id"))
    {
        return format_sail_app_id(&sid);
    }
    if let Some(inst) = extract_str_attr(resource, "service.instance.id") {
        return format_sail_app_id(&inst);
    }
    if let Some(svc) = extract_str_attr(resource, "service.name") {
        return format_sail_app_id(&svc.replace('.', "-"));
    }
    "sail-default".to_string()
}

fn extract_resource_map(resource: Option<&Resource>) -> BTreeMap<String, Value> {
    resource
        .map(|r| kv_slice_to_map(&r.attributes))
        .unwrap_or_default()
}

fn kv_slice_to_map(kvs: &[KeyValue]) -> BTreeMap<String, Value> {
    let mut map = BTreeMap::new();
    for kv in kvs {
        if is_sensitive_key(&kv.key) {
            map.insert(kv.key.clone(), Value::String(REDACTED.to_string()));
        } else if let Some(mut val) = kv.value.as_ref().and_then(any_value_to_json) {
            redact_json_value(&mut val);
            map.insert(kv.key.clone(), val);
        }
    }
    map
}

fn has_attribute(kvs: &[KeyValue], key: &str) -> bool {
    kvs.iter().any(|kv| kv.key == key && kv.value.is_some())
}

fn any_value_to_json(av: &AnyValue) -> Option<Value> {
    match av.value.as_ref()? {
        any_value::Value::StringValue(s) => Some(Value::String(s.clone())),
        any_value::Value::BoolValue(b) => Some(Value::Bool(*b)),
        any_value::Value::IntValue(i) => Some(json!(*i)),
        any_value::Value::DoubleValue(d) => serde_json::Number::from_f64(*d).map(Value::Number),
        any_value::Value::ArrayValue(arr) => {
            let items: Vec<Value> = arr.values.iter().filter_map(any_value_to_json).collect();
            Some(Value::Array(items))
        }
        any_value::Value::KvlistValue(kvlist) => {
            let obj: serde_json::Map<String, Value> = kvlist
                .values
                .iter()
                .filter_map(|kv| {
                    if is_sensitive_key(&kv.key) {
                        Some((kv.key.clone(), Value::String(REDACTED.to_string())))
                    } else {
                        kv.value
                            .as_ref()
                            .and_then(any_value_to_json)
                            .map(|v| (kv.key.clone(), v))
                    }
                })
                .collect();
            Some(Value::Object(obj))
        }
        any_value::Value::BytesValue(bytes) => Some(Value::String(hex::encode(bytes))),
        any_value::Value::StringValueStrindex(_) => None,
    }
}

fn any_value_to_raw_string(av: &AnyValue) -> Option<String> {
    match av.value.as_ref()? {
        any_value::Value::StringValue(s) => Some(s.clone()),
        other => any_value_to_json(&AnyValue {
            value: Some(other.clone()),
        })
        .map(|v| v.to_string()),
    }
}

fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    const PATTERNS: &[&str] = &[
        "password",
        "passwd",
        "secret",
        "token",
        "credential",
        "authorization",
        "api_key",
        "apikey",
        "access_key",
        "private_key",
        "keytab",
        "sas_key",
        "account_key",
    ];
    PATTERNS.iter().any(|p| lower.contains(p))
}

fn redact_json_value(val: &mut Value) {
    match val {
        Value::Object(map) => {
            let option_key_sensitive = matches!(
                map.get("type").and_then(Value::as_str),
                Some("option_created" | "option_updated")
            ) && map
                .get("key")
                .and_then(Value::as_str)
                .is_some_and(is_sensitive_key);

            for (k, v) in map.iter_mut() {
                if is_sensitive_key(k) || (option_key_sensitive && k == "value") {
                    *v = Value::String(REDACTED.to_string());
                } else {
                    redact_json_value(v);
                }
            }
        }
        Value::Array(arr) => {
            for item in arr {
                redact_json_value(item);
            }
        }
        Value::String(s) => {
            let trimmed = s.trim_start();
            if trimmed.starts_with('{') || trimmed.starts_with('[') {
                if let Ok(mut nested) = serde_json::from_str::<Value>(trimmed) {
                    redact_json_value(&mut nested);
                    if let Ok(reencoded) = serde_json::to_string(&nested) {
                        *s = reencoded;
                        return;
                    }
                }
            }
            *s = scrub_sensitive_text(s);
        }
        _ => {}
    }
}

fn sanitize_log_body(raw: &str) -> String {
    let trimmed = raw.trim_start();
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        if let Ok(mut parsed) = serde_json::from_str::<Value>(trimmed) {
            redact_json_value(&mut parsed);
            if let Ok(out) = serde_json::to_string(&parsed) {
                return out;
            }
        }
    }
    scrub_sensitive_text(raw)
}

fn scrub_sensitive_text(input: &str) -> String {
    let mut out = scrub_url_userinfo(input);
    for prefix in [
        ";token=",
        "?token=",
        "&token=",
        "token=",
        "password=",
        "passwd=",
        "secret=",
        "access_key=",
        "secret_access_key=",
        "api_key=",
    ] {
        out = scrub_kv_param(&out, prefix);
    }
    out = scrub_bearer_scheme(&out);
    out
}

fn scrub_url_userinfo(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(scheme_pos) = rest.find("://") {
        let after_scheme_idx = scheme_pos + 3;
        result.push_str(&rest[..after_scheme_idx]);
        rest = &rest[after_scheme_idx..];

        let authority_end = rest
            .find(['/', '?', '#', ' ', '"', '\''])
            .unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if let Some(at_pos) = authority.rfind('@') {
            let userinfo = &authority[..at_pos];
            if let Some(colon_pos) = userinfo.find(':') {
                result.push_str(&userinfo[..=colon_pos]);
                result.push_str(REDACTED);
                result.push_str(&authority[at_pos..]);
            } else {
                result.push_str(authority);
            }
        } else {
            result.push_str(authority);
        }
        rest = &rest[authority_end..];
    }
    result.push_str(rest);
    result
}

fn scrub_kv_param(input: &str, prefix: &str) -> String {
    let lower = input.to_ascii_lowercase();
    let prefix_lower = prefix.to_ascii_lowercase();
    let Some(_) = lower.find(&prefix_lower) else {
        return input.to_string();
    };

    let mut result = String::with_capacity(input.len());
    let mut cursor = 0;
    while let Some(rel_idx) = lower[cursor..].find(&prefix_lower) {
        let abs_idx = cursor + rel_idx;
        if prefix_lower == "token=" && abs_idx > 0 {
            let prev = input.as_bytes()[abs_idx - 1];
            if prev.is_ascii_alphanumeric() || prev == b'_' {
                result.push_str(&input[cursor..abs_idx + prefix.len()]);
                cursor = abs_idx + prefix.len();
                continue;
            }
        }
        let val_start = abs_idx + prefix.len();
        result.push_str(&input[cursor..val_start]);
        let val_len = input[val_start..]
            .find([';', '&', ' ', '"', '\'', '\n', '\r', ','])
            .unwrap_or(input.len() - val_start);
        result.push_str(REDACTED);
        cursor = val_start + val_len;
    }
    result.push_str(&input[cursor..]);
    result
}

fn scrub_bearer_scheme(input: &str) -> String {
    let lower = input.to_ascii_lowercase();
    let needle = "bearer ";
    if !lower.contains(needle) {
        return input.to_string();
    }
    let mut result = String::with_capacity(input.len());
    let mut cursor = 0;
    while let Some(rel_idx) = lower[cursor..].find(needle) {
        let abs_idx = cursor + rel_idx;
        let tok_start = abs_idx + needle.len();
        result.push_str(&input[cursor..tok_start]);
        let tok_len = input[tok_start..]
            .find([' ', '"', '\'', ';', ',', '\n', '\r'])
            .unwrap_or(input.len() - tok_start);
        if tok_len > 0 {
            result.push_str(REDACTED);
        }
        cursor = tok_start + tok_len;
    }
    result.push_str(&input[cursor..]);
    result
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn extract_str_attr(map: &BTreeMap<String, Value>, key: &str) -> Option<String> {
    match map.get(key)? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn extract_i64_attr(map: &BTreeMap<String, Value>, key: &str) -> Option<i64> {
    match map.get(key)? {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok())),
        Value::String(s) => s.parse::<i64>().ok(),
        _ => None,
    }
}

fn non_empty(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_string())
}

fn non_empty_ref(s: &str) -> Option<&str> {
    (!s.is_empty()).then_some(s)
}

fn non_empty_hex(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() || bytes.iter().all(|&b| b == 0) {
        None
    } else {
        Some(hex::encode(bytes))
    }
}

fn nanos_to_datetime(nanos: u64) -> DateTime<Utc> {
    if nanos == 0 {
        return Utc::now();
    }
    let secs = (nanos / 1_000_000_000) as i64;
    let nsecs = (nanos % 1_000_000_000) as u32;
    Utc.timestamp_opt(secs, nsecs)
        .single()
        .unwrap_or_else(Utc::now)
}

// ============================================================================
// Axum OTLP/HTTP Router (/v1/traces, /v1/metrics, /v1/logs)
// ============================================================================

pub fn otlp_http_router(ingestor: OtlpIngestor) -> Router {
    Router::new()
        .route("/v1/traces", post(http_export_traces))
        .route("/v1/metrics", post(http_export_metrics))
        .route("/v1/logs", post(http_export_logs))
        .layer(DefaultBodyLimit::max(MAX_COMPRESSED_BODY_BYTES))
        .with_state(ingestor)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OtlpEncoding {
    Protobuf,
    Json,
}

fn detect_encoding(headers: &HeaderMap) -> Result<OtlpEncoding, StatusCode> {
    let Some(ct) = headers.get(header::CONTENT_TYPE) else {
        return Ok(OtlpEncoding::Protobuf);
    };
    let ct_str = ct.to_str().map_err(|_| StatusCode::BAD_REQUEST)?;
    let media_type = ct_str.split(';').next().unwrap_or("").trim();
    if media_type.is_empty() || media_type.eq_ignore_ascii_case("application/x-protobuf") {
        Ok(OtlpEncoding::Protobuf)
    } else if media_type.eq_ignore_ascii_case("application/json") {
        Ok(OtlpEncoding::Json)
    } else {
        Err(StatusCode::UNSUPPORTED_MEDIA_TYPE)
    }
}

fn decode_body_bytes(headers: &HeaderMap, body: Bytes) -> Result<Vec<u8>, StatusCode> {
    let Some(ce) = headers.get(header::CONTENT_ENCODING) else {
        return Ok(body.to_vec());
    };
    let ce_str = ce.to_str().map_err(|_| StatusCode::BAD_REQUEST)?.trim();
    if ce_str.is_empty() || ce_str.eq_ignore_ascii_case("identity") {
        Ok(body.to_vec())
    } else if ce_str.eq_ignore_ascii_case("gzip") {
        let decoder = GzDecoder::new(&body[..]);
        let mut out = Vec::new();
        decoder
            .take(MAX_DECOMPRESSED_BODY_BYTES + 1)
            .read_to_end(&mut out)
            .map_err(|_| StatusCode::BAD_REQUEST)?;
        if out.len() as u64 > MAX_DECOMPRESSED_BODY_BYTES {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        Ok(out)
    } else {
        Err(StatusCode::UNSUPPORTED_MEDIA_TYPE)
    }
}

fn encode_otlp_response<M>(encoding: OtlpEncoding, resp: &M) -> Response
where
    M: Message + Serialize,
{
    match encoding {
        OtlpEncoding::Protobuf => {
            let bytes = resp.encode_to_vec();
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/x-protobuf")],
                bytes,
            )
                .into_response()
        }
        OtlpEncoding::Json => {
            let bytes = serde_json::to_vec(resp).unwrap_or_else(|_| b"{}".to_vec());
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                bytes,
            )
                .into_response()
        }
    }
}

fn map_ingest_err_http(err: OtlpIngestError) -> StatusCode {
    match err {
        OtlpIngestError::QueueFull => StatusCode::TOO_MANY_REQUESTS,
        OtlpIngestError::Closed => StatusCode::SERVICE_UNAVAILABLE,
    }
}

fn normalize_otlp_metrics_json(val: &mut Value) {
    match val {
        Value::Object(map) => {
            if let Some(Value::String(s)) = map.get("asInt") {
                if let Ok(parsed) = s.parse::<i64>() {
                    map.insert("asInt".to_string(), Value::Number(parsed.into()));
                }
            }
            for v in map.values_mut() {
                normalize_otlp_metrics_json(v);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                normalize_otlp_metrics_json(item);
            }
        }
        _ => {}
    }
}

fn verify_http_auth(ingestor: &OtlpIngestor, headers: &HeaderMap) -> Result<(), StatusCode> {
    let auth_header = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    if ingestor.check_bearer_auth(auth_header) {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn http_export_traces(
    State(ingestor): State<OtlpIngestor>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, StatusCode> {
    verify_http_auth(&ingestor, &headers)?;
    let encoding = detect_encoding(&headers)?;
    let raw = decode_body_bytes(&headers, body)?;
    let req = match encoding {
        OtlpEncoding::Protobuf => {
            ExportTraceServiceRequest::decode(&raw[..]).map_err(|_| StatusCode::BAD_REQUEST)?
        }
        OtlpEncoding::Json => serde_json::from_slice::<ExportTraceServiceRequest>(&raw)
            .map_err(|_| StatusCode::BAD_REQUEST)?,
    };
    ingestor.ingest_traces(req).map_err(map_ingest_err_http)?;
    Ok(encode_otlp_response(
        encoding,
        &ExportTraceServiceResponse {
            partial_success: None,
        },
    ))
}

async fn http_export_metrics(
    State(ingestor): State<OtlpIngestor>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, StatusCode> {
    verify_http_auth(&ingestor, &headers)?;
    let encoding = detect_encoding(&headers)?;
    let raw = decode_body_bytes(&headers, body)?;
    let req = match encoding {
        OtlpEncoding::Protobuf => {
            ExportMetricsServiceRequest::decode(&raw[..]).map_err(|_| StatusCode::BAD_REQUEST)?
        }
        OtlpEncoding::Json => {
            let mut json_val =
                serde_json::from_slice::<Value>(&raw).map_err(|_| StatusCode::BAD_REQUEST)?;
            normalize_otlp_metrics_json(&mut json_val);
            serde_json::from_value::<ExportMetricsServiceRequest>(json_val)
                .map_err(|_| StatusCode::BAD_REQUEST)?
        }
    };
    ingestor.ingest_metrics(req).map_err(map_ingest_err_http)?;
    Ok(encode_otlp_response(
        encoding,
        &ExportMetricsServiceResponse {
            partial_success: None,
        },
    ))
}

async fn http_export_logs(
    State(ingestor): State<OtlpIngestor>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, StatusCode> {
    verify_http_auth(&ingestor, &headers)?;
    let encoding = detect_encoding(&headers)?;
    let raw = decode_body_bytes(&headers, body)?;
    let req = match encoding {
        OtlpEncoding::Protobuf => {
            ExportLogsServiceRequest::decode(&raw[..]).map_err(|_| StatusCode::BAD_REQUEST)?
        }
        OtlpEncoding::Json => serde_json::from_slice::<ExportLogsServiceRequest>(&raw)
            .map_err(|_| StatusCode::BAD_REQUEST)?,
    };
    ingestor.ingest_logs(req).map_err(map_ingest_err_http)?;
    Ok(encode_otlp_response(
        encoding,
        &ExportLogsServiceResponse {
            partial_success: None,
        },
    ))
}

// ============================================================================
// Tonic OTLP/gRPC Services (TraceService, MetricsService, LogsService)
// ============================================================================

#[derive(Clone)]
struct OtlpGrpcService {
    ingestor: OtlpIngestor,
}

fn map_ingest_err_grpc(err: OtlpIngestError) -> tonic::Status {
    match err {
        OtlpIngestError::QueueFull => {
            tonic::Status::resource_exhausted("OTLP ingest queue is full")
        }
        OtlpIngestError::Closed => tonic::Status::unavailable("OTLP processor is shut down"),
    }
}

fn verify_grpc_auth(
    ingestor: &OtlpIngestor,
    metadata: &tonic::metadata::MetadataMap,
) -> Result<(), tonic::Status> {
    let auth_header = metadata.get("authorization").and_then(|v| v.to_str().ok());
    if ingestor.check_bearer_auth(auth_header) {
        Ok(())
    } else {
        Err(tonic::Status::unauthenticated(
            "Missing or invalid bearer token",
        ))
    }
}

#[tonic::async_trait]
impl TraceService for OtlpGrpcService {
    async fn export(
        &self,
        request: tonic::Request<ExportTraceServiceRequest>,
    ) -> Result<tonic::Response<ExportTraceServiceResponse>, tonic::Status> {
        verify_grpc_auth(&self.ingestor, request.metadata())?;
        self.ingestor
            .ingest_traces(request.into_inner())
            .map_err(map_ingest_err_grpc)?;
        Ok(tonic::Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl MetricsService for OtlpGrpcService {
    async fn export(
        &self,
        request: tonic::Request<ExportMetricsServiceRequest>,
    ) -> Result<tonic::Response<ExportMetricsServiceResponse>, tonic::Status> {
        verify_grpc_auth(&self.ingestor, request.metadata())?;
        self.ingestor
            .ingest_metrics(request.into_inner())
            .map_err(map_ingest_err_grpc)?;
        Ok(tonic::Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl LogsService for OtlpGrpcService {
    async fn export(
        &self,
        request: tonic::Request<ExportLogsServiceRequest>,
    ) -> Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status> {
        verify_grpc_auth(&self.ingestor, request.metadata())?;
        self.ingestor
            .ingest_logs(request.into_inner())
            .map_err(map_ingest_err_grpc)?;
        Ok(tonic::Response::new(ExportLogsServiceResponse {
            partial_success: None,
        }))
    }
}

pub async fn spawn_otlp_grpc_server(
    addr: SocketAddr,
    ingestor: OtlpIngestor,
) -> Result<(
    SocketAddr,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<()>>,
)> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let bound_addr = listener.local_addr()?;
    let incoming = tokio_stream_from_listener(listener);
    let svc = Arc::new(OtlpGrpcService { ingestor });

    let max_msg_bytes = MAX_DECOMPRESSED_BODY_BYTES as usize;
    let trace_svc = TraceServiceServer::new((*svc).clone())
        .max_decoding_message_size(max_msg_bytes)
        .accept_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Gzip);
    let metrics_svc = MetricsServiceServer::new((*svc).clone())
        .max_decoding_message_size(max_msg_bytes)
        .accept_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Gzip);
    let logs_svc = LogsServiceServer::new((*svc).clone())
        .max_decoding_message_size(max_msg_bytes)
        .accept_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Gzip);

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    info!("OTLP/gRPC server listening on {}", bound_addr);

    let handle = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(trace_svc)
            .add_service(metrics_svc)
            .add_service(logs_svc)
            .serve_with_incoming_shutdown(incoming, async {
                let _ = shutdown_rx.await;
            })
            .await
            .map_err(|e| anyhow!("OTLP/gRPC server error: {}", e))
    });

    Ok((bound_addr, shutdown_tx, handle))
}

fn tokio_stream_from_listener(
    listener: tokio::net::TcpListener,
) -> impl tokio_stream_compat::Stream<Item = std::io::Result<tokio::net::TcpStream>> {
    tokio_stream_compat::TcpListenerStream::new(listener)
}

mod tokio_stream_compat {
    pub use futures_core_stream::Stream;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::net::{TcpListener, TcpStream};

    mod futures_core_stream {
        pub use tonic::codegen::tokio_stream::Stream;
    }

    pub struct TcpListenerStream {
        inner: TcpListener,
    }

    impl TcpListenerStream {
        pub fn new(inner: TcpListener) -> Self {
            Self { inner }
        }
    }

    impl Stream for TcpListenerStream {
        type Item = std::io::Result<TcpStream>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.inner.poll_accept(cx) {
                Poll::Ready(Ok((stream, _))) => Poll::Ready(Some(Ok(stream))),
                Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
                Poll::Pending => Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};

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

    #[test]
    fn test_sail_system_lifecycle_projection() {
        let mut projector = SailProjector::new();
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "sail.driver")],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![
                        LogRecord {
                            time_unix_nano: 1_700_000_000_000_000_000,
                            event_name: SAIL_SYSTEM_EVENT_NAME.to_string(),
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(
                                    r#"{"type":"session_created","session_id":"sess-42","client_session_id":"cli-1","user_id":"alice","status":"RUNNING","created_at":"2026-12-03T10:00:00Z"}"#.to_string(),
                                )),
                            }),
                            ..Default::default()
                        },
                        LogRecord {
                            time_unix_nano: 1_700_000_001_000_000_000,
                            event_name: SAIL_SYSTEM_EVENT_NAME.to_string(),
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(
                                    r#"{"type":"job_created","session_id":"sess-42","job_id":7,"status":"RUNNING","created_at":"2026-12-03T10:00:01Z"}"#.to_string(),
                                )),
                            }),
                            ..Default::default()
                        },
                        LogRecord {
                            time_unix_nano: 1_700_000_002_000_000_000,
                            event_name: SAIL_SYSTEM_EVENT_NAME.to_string(),
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(
                                    r#"{"type":"task_created","session_id":"sess-42","job_id":7,"stage":0,"partition":3,"attempt":0,"status":"RUNNING","created_at":"2026-12-03T10:00:02Z"}"#.to_string(),
                                )),
                            }),
                            ..Default::default()
                        },
                        LogRecord {
                            time_unix_nano: 1_700_000_004_500_000_000,
                            event_name: SAIL_SYSTEM_EVENT_NAME.to_string(),
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(
                                    r#"{"type":"task_updated","session_id":"sess-42","job_id":7,"stage":0,"partition":3,"attempt":0,"status":"SUCCEEDED","updated_at":"2026-12-03T10:00:04.500Z"}"#.to_string(),
                                )),
                            }),
                            ..Default::default()
                        },
                        LogRecord {
                            time_unix_nano: 1_700_000_005_000_000_000,
                            event_name: SAIL_SYSTEM_EVENT_NAME.to_string(),
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(
                                    r#"{"type":"session_updated","session_id":"sess-42","status":"DELETED","updated_at":"2026-12-03T10:00:05Z"}"#.to_string(),
                                )),
                            }),
                            ..Default::default()
                        },
                    ],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let batch = projector.process_logs(&req);
        assert_eq!(batch.logs.len(), 5);
        assert_eq!(batch.spark_events.len(), 5);
        assert_eq!(batch.spark_events[0].app_id, "sail-sess-42");
        assert_eq!(
            batch.spark_events[0].event_type,
            "SparkListenerApplicationStart"
        );
        assert_eq!(batch.spark_events[1].event_type, "SparkListenerJobStart");
        assert_eq!(batch.spark_events[1].job_id, Some(7));
        assert_eq!(batch.spark_events[3].event_type, "SparkListenerTaskEnd");
        assert_eq!(batch.spark_events[3].duration_ms, Some(2500));
        assert_eq!(
            batch.spark_events[4].event_type,
            "SparkListenerApplicationEnd"
        );

        // Subsequent spans for the same (app_id, job_id) must NOT emit duplicate TaskEnd events
        let trace_req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: None,
                scope_spans: vec![ScopeSpans {
                    scope: None,
                    spans: vec![Span {
                        trace_id: vec![1; 16],
                        span_id: vec![2; 8],
                        name: "ProjectionExec".to_string(),
                        start_time_unix_nano: 1_700_000_002_000_000_000,
                        end_time_unix_nano: 1_700_000_004_000_000_000,
                        attributes: vec![
                            kv_str("session.id", "sess-42"),
                            kv_int("execution.job.id", 7),
                            kv_int("execution.partition", 3),
                        ],
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let span_batch = projector.process_traces(&trace_req);
        assert_eq!(span_batch.spans.len(), 1);
        assert!(
            span_batch.spark_events.is_empty(),
            "Expected no duplicate SparkEvents when sail.system tasks were already seen"
        );
    }

    #[test]
    fn test_local_job_runner_span_fallback_and_parent_dedup() {
        let mut projector = SailProjector::new();
        let trace_req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "sail.local")],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_spans: vec![ScopeSpans {
                    scope: None,
                    spans: vec![
                        Span {
                            trace_id: vec![0xaa; 16],
                            span_id: vec![0x01; 8],
                            parent_span_id: vec![],
                            name: "ProjectionExec".to_string(),
                            start_time_unix_nano: 1_700_000_000_000_000_000,
                            end_time_unix_nano: 1_700_000_000_150_000_000,
                            attributes: vec![
                                kv_str("session.id", "local-1"),
                                kv_int("execution.job.id", 1),
                                kv_int("execution.partition", 0),
                            ],
                            ..Default::default()
                        },
                        Span {
                            trace_id: vec![0xaa; 16],
                            span_id: vec![0x02; 8],
                            parent_span_id: vec![0x01; 8],
                            name: "FilterExec".to_string(),
                            start_time_unix_nano: 1_700_000_000_010_000_000,
                            end_time_unix_nano: 1_700_000_000_120_000_000,
                            attributes: vec![
                                kv_str("session.id", "local-1"),
                                kv_int("execution.job.id", 1),
                                kv_int("execution.partition", 0),
                            ],
                            ..Default::default()
                        },
                    ],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let batch = projector.process_traces(&trace_req);
        assert_eq!(batch.spans.len(), 2);
        // 1 synthetic ApplicationStart + 1 TaskEnd (only root partition span, not child FilterExec)
        assert_eq!(batch.spark_events.len(), 2);
        assert_eq!(
            batch.spark_events[0].event_type,
            "SparkListenerApplicationStart"
        );
        assert_eq!(batch.spark_events[0].app_id, "sail-local-1");
        assert_eq!(batch.spark_events[1].event_type, "SparkListenerTaskEnd");
        assert_eq!(batch.spark_events[1].duration_ms, Some(150));
    }

    #[test]
    fn test_malformed_sail_system_body_persists_raw_log_without_failing() {
        let mut projector = SailProjector::new();
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.instance.id", "pod-xyz")],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![LogRecord {
                        time_unix_nano: 1_700_000_000_000_000_000,
                        event_name: SAIL_SYSTEM_EVENT_NAME.to_string(),
                        body: Some(AnyValue {
                            value: Some(any_value::Value::StringValue("{not-valid-json".into())),
                        }),
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let batch = projector.process_logs(&req);
        assert_eq!(batch.logs.len(), 1);
        assert_eq!(batch.logs[0].app_id, "sail-pod-xyz");
        assert_eq!(batch.logs[0].body.as_deref(), Some("{not-valid-json"));
        assert!(batch.spark_events.is_empty());
    }

    #[test]
    fn test_secret_redaction_in_attributes_options_and_urls() {
        let mut projector = SailProjector::new();
        let log_req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![
                        kv_str("service.name", "sail.driver"),
                        kv_str("aws_secret_access_key", "AKIA-SUPER-SECRET"),
                    ],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records: vec![
                        LogRecord {
                            time_unix_nano: 1_700_000_000_000_000_000,
                            event_name: SAIL_SYSTEM_EVENT_NAME.to_string(),
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(
                                    r#"{"type":"option_created","key":"s3.secret_access_key","value":"top-secret-s3"}"#.into(),
                                )),
                            }),
                            ..Default::default()
                        },
                        LogRecord {
                            time_unix_nano: 1_700_000_001_000_000_000,
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(
                                    "Connected to sc://cluster.local:15002;token=my-jwt-tok and postgres://admin:hunter2@db.internal:5432/prod".into(),
                                )),
                            }),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        let log_batch = projector.process_logs(&log_req);
        assert!(!log_batch.logs[0]
            .resource_json
            .contains("AKIA-SUPER-SECRET"));
        assert!(log_batch.logs[0].resource_json.contains(REDACTED));
        let opt_body = log_batch.logs[0].body.as_deref().unwrap();
        assert!(!opt_body.contains("top-secret-s3"));
        assert!(opt_body.contains(REDACTED));

        let conn_body = log_batch.logs[1].body.as_deref().unwrap();
        assert!(!conn_body.contains("my-jwt-tok"));
        assert!(!conn_body.contains("hunter2"));
        assert!(conn_body.contains(";token=[REDACTED]"));
        assert!(conn_body.contains("postgres://admin:[REDACTED]@db.internal:5432/prod"));

        // Embedded JSON inside object_store.options span attribute is also redacted
        let trace_req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![Span {
                        trace_id: vec![1; 16],
                        span_id: vec![2; 8],
                        name: "ObjectStoreRead".to_string(),
                        start_time_unix_nano: 1_700_000_000_000_000_000,
                        end_time_unix_nano: 1_700_000_000_010_000_000,
                        attributes: vec![
                            kv_str("session.id", "sec-1"),
                            kv_str(
                                "object_store.options",
                                r#"{"endpoint":"https://s3.local","secret_access_key":"raw-key-999"}"#,
                            ),
                            kv_str("partition_key", "2026-12-03"),
                        ],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let trace_batch = projector.process_traces(&trace_req);
        let attrs = &trace_batch.spans[0].attributes_json;
        assert!(!attrs.contains("raw-key-999"));
        assert!(
            attrs.contains("2026-12-03"),
            "non-secret partition_key must be preserved"
        );
    }

    #[test]
    fn test_bounded_projector_state_eviction_and_session_cleanup() {
        let mut projector = SailProjector::with_capacities(2, 2, 2);

        for i in 0..5u64 {
            let req = ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    scope_logs: vec![ScopeLogs {
                        log_records: vec![LogRecord {
                            time_unix_nano: 1_700_000_000_000_000_000 + i,
                            event_name: SAIL_SYSTEM_EVENT_NAME.to_string(),
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(format!(
                                    r#"{{"type":"task_created","session_id":"s-{i}","job_id":{i},"stage":0,"partition":0,"attempt":0,"status":"RUNNING","created_at":"2026-12-03T10:00:00Z"}}"#
                                ))),
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            };
            let _ = projector.process_logs(&req);
        }

        assert!(projector.task_start_times.len() <= 2);
        assert!(projector.system_task_jobs.set.len() <= 2);

        // Deleting session s-4 removes its in-flight task entry immediately
        let del_req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![LogRecord {
                        time_unix_nano: 1_700_000_010_000_000_000,
                        event_name: SAIL_SYSTEM_EVENT_NAME.to_string(),
                        body: Some(AnyValue {
                            value: Some(any_value::Value::StringValue(
                                r#"{"type":"session_updated","session_id":"s-4","status":"DELETED","updated_at":"2026-12-03T10:00:10Z"}"#.into(),
                            )),
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let _ = projector.process_logs(&del_req);
        assert_eq!(projector.task_start_times.len(), 1);
    }
}
