# Sail OTLP Ingestion Design for `spark-history-server-rs`

## Context & Goal

LakeSail / Sail (`lakehq/sail`) executes DataFusion physical plans over Spark Connect (`sc://`) rather than running a JVM `SparkContext`, so it does not write Apache Spark `SparkListener*` JSONL event log files. Instead, Sail exports execution telemetry over OpenTelemetry (OTLP):

1. **Logs (`event_name = "sail.system"`)**: JSON-serialized `SystemEvent` records (`SessionCreated/Updated`, `JobCreated/Updated`, `StageCreated/Updated`, `TaskCreated/Updated`, `WorkerCreated/Updated`).
2. **Traces**: RPC and DataFusion `TracingExec` physical operator spans (`session.id`, `execution.job.id`, `execution.stage`, `execution.partition`).
3. **Metrics**: DataFusion operator gauges/counters/histograms (`execution.elapsed_compute_time`, `execution.output_row_count`, `execution.output_size`, `execution.memory_used`, `execution.spill_size`, etc.).

This design adds native **OTLP/gRPC** and **OTLP/HTTP** ingestion directly into `spark-history-server-rs` using a **Hybrid storage model**: lossless DuckDB tables for raw OTLP signals (`otel_spans`, `otel_metrics`, `otel_logs`) plus projection into `events` so existing `/api/v1/applications` endpoints and dashboards work seamlessly across both Spark and Sail workloads.

---

## 1. Transport, Configuration & Pipeline

* **Listeners**:
  * **Tonic gRPC (`:4317` by default)**: implements `TraceService`, `MetricsService`, and `LogsService` (`opentelemetry-proto`), supporting direct connections from Sail (`SAIL_TELEMETRY__EXPORTER__OTLP__ENDPOINT=http://host:4317`) which builds exporters with `.with_tonic()`.
  * **Axum HTTP (`:18080`, existing server)**: mounts `POST /v1/traces`, `POST /v1/metrics`, and `POST /v1/logs`, accepting `application/x-protobuf` and `application/json` with optional `Content-Encoding: gzip` for compatibility with `otel-collector` and HTTP ingresses.
* **Async Bounded Queue + Batch Flusher**:
  * Handlers decode `Export{Trace,Metrics,Logs}ServiceRequest` payloads and push onto a bounded `tokio::sync::mpsc` channel.
  * When full, handlers immediately return HTTP `429 Too Many Requests` or gRPC `RESOURCE_EXHAUSTED` so OTel SDKs / collectors back off and retry cleanly.
  * A background `OtlpBatchProcessor` drains batches by count or `flush_interval_ms`, flushing via DuckDB `Appender`s into `otel_*` tables and inserting synthesized `SparkEvent` rows into `events`.
* **Configuration (`[otlp]` in `config/settings.toml` & CLI)**:
  * `enabled = true`, `grpc_port = 4317`, `http_enabled = true`, `max_queue_batches = 1024`, `batch_size = 2000`, `flush_interval_ms = 1000`.
  * CLI flags: `--otlp-grpc-port <PORT>`, `--no-otlp`.

---

## 2. DuckDB Schema & Sail-to-Spark Event Mapping

### Raw OTLP Tables
* **`otel_spans`**: `trace_id`, `span_id`, `parent_span_id`, `app_id`, `name`, `kind`, `start_time`, `end_time`, `duration_ms`, `status_code`, `status_message`, `job_id`, `stage_id`, `partition_id`, `attributes_json`, `resource_json`
* **`otel_metrics`**: `timestamp`, `start_timestamp`, `app_id`, `name`, `unit`, `metric_type`, `value_double`, `value_int`, `job_id`, `stage_id`, `partition_id`, `operator_id`, `operator_name`, `attributes_json`, `resource_json`
* **`otel_logs`**: `timestamp`, `app_id`, `severity_text`, `event_name`, `body`, `trace_id`, `span_id`, `attributes_json`, `resource_json`

### `app_id` Resolution
1. `session_id` inside `sail.system` log event payload $\rightarrow$ `sail-<session_id>`
2. `session.id` span/metric/log attribute $\rightarrow$ `sail-<session.id>`
3. Fallback for older Sail builds without `session.id` on metrics: `resource["service.instance.id"]`, then `resource["service.name"]` (`sail-<value>`).

### Projection into `events`
* **`sail.system` log events** map 1:1 with `"Engine": "sail"` in `raw_data`:
  * `SessionCreated` / `SessionUpdated(DELETED)` $\rightarrow$ `SparkListenerApplicationStart` / `SparkListenerApplicationEnd`
  * `JobCreated` / `JobUpdated(SUCCEEDED|FAILED|CANCELED)` $\rightarrow$ `SparkListenerJobStart` / `SparkListenerJobEnd`
  * `StageCreated` / `StageUpdated(INACTIVE)` $\rightarrow$ `SparkListenerStageSubmitted` / `SparkListenerStageCompleted`
  * `TaskCreated` / `TaskUpdated(SUCCEEDED|FAILED|CANCELED)` $\rightarrow$ `SparkListenerTaskStart` / `SparkListenerTaskEnd`
  * `WorkerCreated` / `WorkerUpdated(COMPLETED|FAILED)` $\rightarrow$ `SparkListenerExecutorAdded` / `SparkListenerExecutorRemoved`
* **`LocalJobRunner` / Traces-only Fallback**:
  * Emits a synthetic `SparkListenerApplicationStart` on the first span/metric for an unseen `app_id` if no `SessionCreated` log arrived.
  * Maps completed root partition spans (`execution.partition` + `execution.job.id`) to `SparkListenerTaskEnd` only when `sail.system` task events have not already been observed for `(app_id, job_id)`.

---

## 3. Query APIs, Error Handling & Verification

* **Real DuckDB `events` Queries**:
  * Wire `DuckDbStore::get_applications`, `get`, `get_application_jobs`, `get_application_stages`, and `get_executor_summary` to query `events` so both Spark event logs and Sail sessions appear in `/api/v1/applications` and `/api/v1/applications/:app_id/*`.
* **Raw OTLP Endpoints**:
  * `GET /api/v1/applications/:app_id/otel/spans` (`?jobId=&stageId=&limit=`)
  * `GET /api/v1/applications/:app_id/otel/metrics` (`?name=&jobId=&operatorName=&limit=`)
  * `GET /api/v1/applications/:app_id/otel/logs` (`?eventName=&limit=`)
* **Resilience & Shutdown**:
  * Invalid `sail.system` JSON bodies still persist raw in `otel_logs` without failing the batch.
  * Graceful shutdown drains pending OTLP batches before closing DuckDB workers.
* **Verification**:
  * Unit tests for `sail.system` mapping, `LocalJobRunner` span fallback, and deduplication.
  * Integration tests for Tonic OTLP/gRPC, Axum OTLP/HTTP (`application/x-protobuf`, `gzip`, `application/json`), `/api/v1/applications` + `/otel/*` queries, and `429` / `RESOURCE_EXHAUSTED` backpressure.
