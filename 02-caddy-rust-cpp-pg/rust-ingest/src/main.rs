use axum::{
    extract::State,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::env;

#[derive(Deserialize)]
struct MetricPayload {
    host_id: String,
    cpu_pct: f64,
    mem_pct: f64,
    io_wait_pct: f64,
    load_1m: f64,
}

#[derive(Serialize)]
struct IngestResponse {
    status: &'static str,
    host_id: String,
}

async fn health() -> &'static str {
    "ok"
}

async fn ingest_metric(
    State(pool): State<PgPool>,
    Json(p): Json<MetricPayload>,
) -> Result<(StatusCode, Json<IngestResponse>), (StatusCode, String)> {
    sqlx::query("INSERT INTO hosts (id) VALUES ($1) ON CONFLICT (id) DO NOTHING")
        .bind(&p.host_id)
        .execute(&pool)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    sqlx::query(
        "INSERT INTO metric_samples (host_id, cpu_pct, mem_pct, io_wait_pct, load_1m) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(&p.host_id)
    .bind(p.cpu_pct)
    .bind(p.mem_pct)
    .bind(p.io_wait_pct)
    .bind(p.load_1m)
    .execute(&pool)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    Ok((
        StatusCode::CREATED,
        Json(IngestResponse {
            status: "ingested",
            host_id: p.host_id,
        }),
    ))
}

#[tokio::main]
async fn main() {
    let db_url = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://ingest_rw:ingest_local_pass@127.0.0.1:5432/telemetry".into());
    let bind_addr = env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:6002".into());

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("Failed to connect to PostgreSQL");

    let app = Router::new()
        .route("/ingest/health", get(health))
        .route("/ingest/metrics", post(ingest_metric))
        .with_state(pool);

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .expect("Failed to bind port 6002");
    println!("ingest-api listening on http://{}", bind_addr);
    axum::serve(listener, app).await.unwrap();
}