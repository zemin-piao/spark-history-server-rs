use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::Json,
    routing::get,
    Router,
};
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use serde::Deserialize;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{error, info};

use crate::analytics_api;
use crate::dashboard;
use crate::models::{ApplicationInfo, ApplicationStatus, VersionInfo};
use crate::otlp::{otlp_http_router, OtelLogQuery, OtelMetricQuery, OtelSpanQuery, OtlpIngestor};
use crate::storage::HistoryProvider;

/// Create the main application router
pub async fn create_app(history_provider: HistoryProvider) -> anyhow::Result<Router> {
    create_app_with_otlp(history_provider, None).await
}

/// Create the main application router with optional OTLP/HTTP ingestion routes
pub async fn create_app_with_otlp(
    history_provider: HistoryProvider,
    otlp_ingestor: Option<OtlpIngestor>,
) -> anyhow::Result<Router> {
    info!("Setting up API routes");

    let mut app = Router::new()
        // API v1 routes
        .route("/api/v1/applications", get(list_applications))
        .route("/api/v1/applications/:app_id", get(get_application))
        .route(
            "/api/v1/applications/:app_id/jobs",
            get(get_application_jobs),
        )
        .route(
            "/api/v1/applications/:app_id/executors",
            get(get_application_executors),
        )
        .route(
            "/api/v1/applications/:app_id/stages",
            get(get_application_stages),
        )
        .route(
            "/api/v1/applications/:app_id/storage/rdd",
            get(get_application_storage),
        )
        .route(
            "/api/v1/applications/:app_id/environment",
            get(get_application_environment),
        )
        .route(
            "/api/v1/applications/:app_id/otel/spans",
            get(get_application_otel_spans),
        )
        .route(
            "/api/v1/applications/:app_id/otel/metrics",
            get(get_application_otel_metrics),
        )
        .route(
            "/api/v1/applications/:app_id/otel/logs",
            get(get_application_otel_logs),
        )
        .route("/api/v1/version", get(get_version))
        // Health check endpoint
        .route("/health", get(health_check))
        // Add analytics routes
        .nest("/api/v1", analytics_api::analytics_router())
        // Add dashboard routes (web UI)
        .nest("/", dashboard::dashboard_router())
        .with_state(history_provider);

    if let Some(ingestor) = otlp_ingestor {
        app = app.merge(otlp_http_router(ingestor));
    }

    let app = app
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive());

    Ok(app)
}

/// Query parameters for application list endpoint
#[derive(Debug, Deserialize)]
struct ApplicationListQuery {
    status: Option<String>,
    #[serde(rename = "minDate")]
    min_date: Option<String>,
    #[serde(rename = "maxDate")]
    max_date: Option<String>,
    #[serde(rename = "minEndDate")]
    min_end_date: Option<String>,
    #[serde(rename = "maxEndDate")]
    max_end_date: Option<String>,
    limit: Option<usize>,
}

/// List all applications with optional filtering
async fn list_applications(
    State(provider): State<HistoryProvider>,
    Query(params): Query<ApplicationListQuery>,
) -> Result<Json<Vec<ApplicationInfo>>, StatusCode> {
    info!("GET /api/v1/applications - params: {:?}", params);

    // Parse status filter
    let status_filter: Option<Vec<ApplicationStatus>> = params.status.as_ref().map(|s| {
        s.split(',')
            .filter_map(|status| match status.trim().to_uppercase().as_str() {
                "RUNNING" => Some(ApplicationStatus::Running),
                "COMPLETED" => Some(ApplicationStatus::Completed),
                _ => None,
            })
            .collect::<Vec<_>>()
    });

    // Parse date filters
    let min_date = parse_date_param(params.min_date.as_deref());
    let max_date = parse_date_param(params.max_date.as_deref());
    let min_end_date = parse_date_param(params.min_end_date.as_deref());
    let max_end_date = parse_date_param(params.max_end_date.as_deref());

    match provider.get_applications(None).await {
        Ok(applications) => {
            let apps: Result<Vec<ApplicationInfo>, _> = applications
                .into_iter()
                .map(serde_json::from_value)
                .collect();
            match apps {
                Ok(mut apps) => {
                    apps.retain(|app| {
                        let Some(attempt) = app.attempts.first() else {
                            return status_filter.is_none()
                                && min_date.is_none()
                                && max_date.is_none()
                                && min_end_date.is_none()
                                && max_end_date.is_none();
                        };
                        if let Some(ref statuses) = status_filter {
                            if !statuses.is_empty() {
                                let app_status = if attempt.completed {
                                    ApplicationStatus::Completed
                                } else {
                                    ApplicationStatus::Running
                                };
                                if !statuses.contains(&app_status) {
                                    return false;
                                }
                            }
                        }
                        if let Some(min_dt) = min_date {
                            if attempt.start_time < min_dt {
                                return false;
                            }
                        }
                        if let Some(max_dt) = max_date {
                            if attempt.start_time > max_dt {
                                return false;
                            }
                        }
                        if let Some(min_end) = min_end_date {
                            if attempt.end_time < min_end {
                                return false;
                            }
                        }
                        if let Some(max_end) = max_end_date {
                            if attempt.end_time > max_end {
                                return false;
                            }
                        }
                        true
                    });
                    let max_limit = params.limit.unwrap_or(1000).min(10_000);
                    apps.truncate(max_limit);
                    info!("Returning {} applications", apps.len());
                    Ok(Json(apps))
                }
                Err(e) => {
                    error!("Failed to deserialize applications: {}", e);
                    Err(StatusCode::INTERNAL_SERVER_ERROR)
                }
            }
        }
        Err(e) => {
            tracing::error!("Failed to get applications: {}", e);
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

/// Get specific application by ID
async fn get_application(
    State(provider): State<HistoryProvider>,
    Path(app_id): Path<String>,
) -> Result<Json<ApplicationInfo>, StatusCode> {
    info!("GET /api/v1/applications/{}", app_id);

    match provider.get_application_summary(&app_id).await {
        Ok(Some(app_value)) => match serde_json::from_value::<ApplicationInfo>(app_value) {
            Ok(app) => {
                info!("Found application: {}", app_id);
                Ok(Json(app))
            }
            Err(e) => {
                error!("Failed to deserialize application {}: {}", app_id, e);
                Err(StatusCode::INTERNAL_SERVER_ERROR)
            }
        },
        Ok(None) => {
            info!("Application not found: {}", app_id);
            Err(StatusCode::NOT_FOUND)
        }
        Err(e) => {
            tracing::error!("Failed to get application {}: {}", app_id, e);
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

/// Get jobs for a specific application
async fn get_application_jobs(
    State(provider): State<HistoryProvider>,
    Path(app_id): Path<String>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    info!("GET /api/v1/applications/{}/jobs", app_id);
    provider
        .get_application_jobs(&app_id)
        .await
        .map(Json)
        .map_err(|e| {
            error!("Failed to get jobs for {}: {}", app_id, e);
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

/// Get executors for a specific application
async fn get_application_executors(
    State(provider): State<HistoryProvider>,
    Path(app_id): Path<String>,
) -> Result<Json<Vec<crate::models::ExecutorSummary>>, StatusCode> {
    info!("GET /api/v1/applications/{}/executors", app_id);

    match provider.get_executors(&app_id).await {
        Ok(executor_values) => {
            let executors: Result<Vec<crate::models::ExecutorSummary>, _> = executor_values
                .into_iter()
                .map(serde_json::from_value)
                .collect();
            match executors {
                Ok(executors) => {
                    info!(
                        "Found {} executors for application: {}",
                        executors.len(),
                        app_id
                    );
                    Ok(Json(executors))
                }
                Err(e) => {
                    error!("Failed to deserialize executors for app {}: {}", app_id, e);
                    Err(StatusCode::INTERNAL_SERVER_ERROR)
                }
            }
        }
        Err(e) => {
            tracing::error!("Failed to get executors for {}: {}", app_id, e);
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

/// Get stages for a specific application
async fn get_application_stages(
    State(provider): State<HistoryProvider>,
    Path(app_id): Path<String>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    info!("GET /api/v1/applications/{}/stages", app_id);
    provider
        .get_application_stages(&app_id)
        .await
        .map(Json)
        .map_err(|e| {
            error!("Failed to get stages for {}: {}", app_id, e);
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

/// Get raw OpenTelemetry spans for a specific application
async fn get_application_otel_spans(
    State(provider): State<HistoryProvider>,
    Path(app_id): Path<String>,
    Query(query): Query<OtelSpanQuery>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    provider
        .get_otel_spans(&app_id, &query)
        .await
        .map(Json)
        .map_err(|e| {
            error!("Failed to get OTel spans for {}: {}", app_id, e);
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

/// Get raw OpenTelemetry metrics for a specific application
async fn get_application_otel_metrics(
    State(provider): State<HistoryProvider>,
    Path(app_id): Path<String>,
    Query(query): Query<OtelMetricQuery>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    provider
        .get_otel_metrics(&app_id, &query)
        .await
        .map(Json)
        .map_err(|e| {
            error!("Failed to get OTel metrics for {}: {}", app_id, e);
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

/// Get raw OpenTelemetry logs for a specific application
async fn get_application_otel_logs(
    State(provider): State<HistoryProvider>,
    Path(app_id): Path<String>,
    Query(query): Query<OtelLogQuery>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    provider
        .get_otel_logs(&app_id, &query)
        .await
        .map(Json)
        .map_err(|e| {
            error!("Failed to get OTel logs for {}: {}", app_id, e);
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

/// Get storage info for a specific application (placeholder)
async fn get_application_storage(
    Path(app_id): Path<String>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    info!("GET /api/v1/applications/{}/storage/rdd", app_id);
    // TODO: Implement RDD storage parsing from event logs
    Ok(Json(vec![]))
}

/// Get environment for a specific application (placeholder)
async fn get_application_environment(
    Path(app_id): Path<String>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    info!("GET /api/v1/applications/{}/environment", app_id);
    // TODO: Implement environment parsing from event logs
    Ok(Json(serde_json::json!({})))
}

/// Get version information
async fn get_version() -> Json<VersionInfo> {
    Json(VersionInfo {
        version: env!("CARGO_PKG_VERSION").to_string(),
    })
}

/// Health check endpoint
async fn health_check() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "healthy",
        "timestamp": Utc::now().to_rfc3339()
    }))
}

/// Parse date parameter in various formats
fn parse_date_param(date_str: Option<&str>) -> Option<DateTime<Utc>> {
    date_str.and_then(|s| {
        // Try parsing as Unix timestamp first
        if let Ok(timestamp) = s.parse::<i64>() {
            return Utc
                .timestamp_opt(timestamp / 1000, ((timestamp % 1000) * 1_000_000) as u32)
                .single();
        }

        // Try parsing as RFC3339/ISO 8601
        if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
            return Some(dt.with_timezone(&Utc));
        }

        // Try parsing as simple date format (YYYY-MM-DD)
        if let Ok(naive_date) =
            NaiveDateTime::parse_from_str(&format!("{}T00:00:00", s), "%Y-%m-%dT%H:%M:%S")
        {
            return Some(Utc.from_utc_datetime(&naive_date));
        }

        None
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_date_param() {
        // Test Unix timestamp
        let dt = parse_date_param(Some("1700486400000")).unwrap();
        assert_eq!(dt.timestamp_millis(), 1700486400000);

        // Test ISO 8601
        let dt = parse_date_param(Some("2023-11-20T12:00:00Z")).unwrap();
        assert_eq!(dt.timestamp_millis(), 1700481600000); // 2023-11-20T12:00:00Z

        // Test simple date (should be midnight UTC)
        let dt = parse_date_param(Some("2023-11-20")).unwrap();
        assert_eq!(dt.timestamp_millis(), 1700438400000); // 2023-11-20T00:00:00Z
    }
}
