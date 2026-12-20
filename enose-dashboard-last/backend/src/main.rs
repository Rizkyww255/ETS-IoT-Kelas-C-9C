mod cosmos;
mod ota;
mod validation;

use axum::{
    Json, Router,
    body::Body,
    extract::{Multipart, State},
    http::{Response, StatusCode, header},
    routing::{get, post},
};
use std::path::PathBuf;
use cosmos::{CosmosClient, CosmosError};
use ota::{OtaCampaignParams, OtaTracker, start_ota_campaign};
use rumqttc::{
    AsyncClient, Event, Incoming, MqttOptions, QoS, SubscribeReasonCode, TlsConfiguration,
    Transport,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    env,
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{RwLock, mpsc};
use tower_http::cors::CorsLayer;
use validation::{DEFAULT_MAX_PAYLOAD_BYTES, ValidationOutcome, validate_message};

const HISTORY_LIMIT: usize = 500;
const QUEUE_CAPACITY: usize = 1_000;

#[derive(Default)]
struct MqttStatus {
    connected: bool,
    subscribed: bool,
}

#[derive(Default)]
struct IngestionCounters {
    received: AtomicU64,
    accepted: AtomicU64,
    rejected: AtomicU64,
    duplicates: AtomicU64,
}

impl IngestionCounters {
    fn snapshot(&self) -> Value {
        json!({
            "received": self.received.load(Ordering::Relaxed),
            "accepted": self.accepted.load(Ordering::Relaxed),
            "rejected": self.rejected.load(Ordering::Relaxed),
            "duplicates": self.duplicates.load(Ordering::Relaxed),
        })
    }
}

#[derive(Clone)]
struct AppState {
    mqtt: Arc<RwLock<MqttStatus>>,
    mqtt_client: AsyncClient,
    cosmos: CosmosClient,
    ota_tracker: OtaTracker,
    pending_messages: Arc<AtomicUsize>,
    counters: Arc<IngestionCounters>,
    devices: Arc<RwLock<HashMap<String, Value>>>,
}

struct WriteJob {
    doc: Value,
    is_qos1_dedup: bool,
    is_dead_letter: bool,
}

/// Load latest telemetry documents from Azure Cosmos DB, ordered oldest-to-newest
/// so the existing dashboard API contract remains identical.
async fn load_history(cosmos: &CosmosClient) -> Result<Vec<Value>, CosmosError> {
    let query = "SELECT c.id, c.received_at_ms, c.payload \
                 FROM c WHERE c.doc_type = @doc_type";

    let mut rows = cosmos
        .query_documents(query, vec![("@doc_type", json!("telemetry"))], 500)
        .await?;

    rows.sort_by_key(|row| {
        row.get("received_at_ms")
            .and_then(Value::as_i64)
            .unwrap_or(0)
    });

    if rows.len() > HISTORY_LIMIT {
        let start = rows.len() - HISTORY_LIMIT;
        rows = rows.split_off(start);
    }

    let messages = rows
        .into_iter()
        .map(|row| {
            let id = row.get("id").cloned().unwrap_or_else(|| json!(""));
            let received_at_ms = row.get("received_at_ms").cloned().unwrap_or_else(|| json!(0));
            let payload = row.get("payload").cloned().unwrap_or_else(|| json!({}));

            json!({
                "id": id,
                "received_at_ms": received_at_ms,
                "payload": payload
            })
        })
        .collect();

    Ok(messages)
}

async fn telemetry(
    State(state): State<AppState>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let (connected, subscribed) = {
        let mqtt = state.mqtt.read().await;
        (mqtt.connected, mqtt.subscribed)
    };

    match load_history(&state.cosmos).await {
        Ok(messages) => {
            let latest = messages.last().cloned();

            Ok(Json(json!({
                "mqtt_connected": connected,
                "mqtt_subscribed": subscribed,
                "latest": latest,
                "messages": messages,
                "database_connected": true,
                "storage": "azure-cosmosdb",
                "pending_messages": state.pending_messages.load(Ordering::Relaxed),
                "counters": state.counters.snapshot()
            })))
        }
        Err(error) => {
            eprintln!("Gagal membaca riwayat Azure Cosmos DB: {error}");

            Err((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "mqtt_connected": connected,
                    "mqtt_subscribed": subscribed,
                    "latest": null,
                    "messages": [],
                    "database_connected": false,
                    "storage": "azure-cosmosdb",
                    "pending_messages": state.pending_messages.load(Ordering::Relaxed),
                    "counters": state.counters.snapshot(),
                    "error": "Riwayat belum bisa dibaca. Periksa koneksi Azure Cosmos DB."
                })),
            ))
        }
    }
}

async fn health(State(state): State<AppState>) -> Json<Value> {
    let (connected, subscribed) = {
        let mqtt = state.mqtt.read().await;
        (mqtt.connected, mqtt.subscribed)
    };
    let db_ok = state.cosmos.verify_connection().await.is_ok();

    Json(json!({
        "status": if connected && db_ok { "ok" } else { "degraded" },
        "broker": "emqx-cloud",
        "storage": "azure-cosmosdb",
        "database": state.cosmos.database,
        "container": state.cosmos.container,
        "mqtt_connected": connected,
        "mqtt_subscribed": subscribed,
        "database_connected": db_ok,
        "pending_messages": state.pending_messages.load(Ordering::Relaxed),
        "counters": state.counters.snapshot()
    }))
}

async fn list_devices(State(state): State<AppState>) -> Json<Value> {
    let map = state.devices.read().await;
    let mut devices: Vec<Value> = map.values().cloned().collect();
    devices.sort_by(|a, b| {
        let da = a.get("device_id").and_then(Value::as_str).unwrap_or("");
        let db = b.get("device_id").and_then(Value::as_str).unwrap_or("");
        da.cmp(db)
    });
    Json(json!({ "devices": devices }))
}

async fn query_by_doc_type(
    cosmos: &CosmosClient,
    doc_type: &str,
    limit: usize,
) -> Result<Vec<Value>, (StatusCode, Json<Value>)> {
    let query = "SELECT * FROM c WHERE c.doc_type = @doc_type";
    let mut rows = cosmos
        .query_documents(query, vec![("@doc_type", json!(doc_type))], 200)
        .await
        .map_err(|err| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": format!("Gagal membaca Cosmos DB: {err}") })),
            )
        })?;

    rows.sort_by(|a, b| {
        let ta = a.get("received_at_ms").and_then(Value::as_i64).unwrap_or(0);
        let tb = b.get("received_at_ms").and_then(Value::as_i64).unwrap_or(0);
        tb.cmp(&ta)
    });
    rows.truncate(limit);
    Ok(rows)
}

async fn list_dead_letters(
    State(state): State<AppState>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let items = query_by_doc_type(&state.cosmos, "dead_letter", 100).await?;
    Ok(Json(json!({
        "count": items.len(),
        "dead_letters": items
    })))
}

async fn list_alarms(
    State(state): State<AppState>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let items = query_by_doc_type(&state.cosmos, "alarm", 100).await?;
    Ok(Json(json!({
        "count": items.len(),
        "alarms": items
    })))
}

async fn list_ota_status(
    State(state): State<AppState>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let events = query_by_doc_type(&state.cosmos, "ota_event", 100).await?;
    let campaigns = query_by_doc_type(&state.cosmos, "ota_campaign", 50).await?;
    Ok(Json(json!({
        "campaigns": campaigns,
        "events": events
    })))
}

async fn trigger_ota_campaign(
    State(state): State<AppState>,
    mut multipart: Multipart,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
    let mut binary: Option<Vec<u8>> = None;
    let mut tenant = String::from("kel1");
    let mut device_id = String::new();
    let mut fw_version = String::new();
    let mut fw_version_code: u64 = 1;
    let mut min_fw_version_code: u64 = 0;
    let mut allow_downgrade = false;
    let mut corrupt_hash = false;
    let mut chunk_size_byte: usize = 2048;
    let mut timeout_unduh_s: u64 = 120;
    let mut timeout_self_test_s: u64 = 30;
    let mut chunk_delay_ms: u64 = 200;

    while let Some(field) = multipart.next_field().await.map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("Multipart tidak valid: {e}") })),
        )
    })? {
        let name = field.name().unwrap_or("").to_string();
        if name == "file" {
            let bytes = field.bytes().await.map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": format!("Gagal membaca berkas biner: {e}") })),
                )
            })?;
            binary = Some(bytes.to_vec());
        } else {
            let text = field.text().await.unwrap_or_default().trim().to_string();
            match name.as_str() {
                "tenant" if !text.is_empty() => tenant = text,
                "device_id" => device_id = text,
                "fw_version" => fw_version = text,
                "fw_version_code" => fw_version_code = text.parse().unwrap_or(1),
                "min_fw_version_code" => min_fw_version_code = text.parse().unwrap_or(0),
                "allow_downgrade" => allow_downgrade = text == "true" || text == "1",
                "corrupt_hash" => corrupt_hash = text == "true" || text == "1",
                "chunk_size_byte" => chunk_size_byte = text.parse().unwrap_or(2048),
                "timeout_unduh_s" => timeout_unduh_s = text.parse().unwrap_or(120),
                "timeout_self_test_s" => timeout_self_test_s = text.parse().unwrap_or(30),
                "chunk_delay_ms" => chunk_delay_ms = text.parse().unwrap_or(200),
                _ => {}
            }
        }
    }

    let Some(bytes) = binary else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Berkas firmware (.bin) wajib disertakan pada field 'file'." })),
        ));
    };

    if device_id.is_empty() || fw_version.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Field 'device_id' dan 'fw_version' wajib diisi." })),
        ));
    }

    let params = OtaCampaignParams {
        tenant,
        device_id,
        fw_version,
        fw_version_code,
        min_fw_version_code,
        allow_downgrade,
        chunk_size_byte,
        timeout_unduh_s,
        timeout_self_test_s,
        chunk_delay_ms,
        corrupt_hash,
    };

    match start_ota_campaign(
        state.mqtt_client.clone(),
        state.cosmos.clone(),
        state.ota_tracker.clone(),
        bytes,
        params,
    )
    .await {
        Ok(campaign) => Ok((StatusCode::ACCEPTED, Json(campaign))),
        Err(err) => Err((StatusCode::BAD_REQUEST, Json(json!({ "error": err })))),
    }
}

async fn update_device_registry(
    devices: &RwLock<HashMap<String, Value>>,
    doc: &Value,
    subtopic: Option<&str>,
) {
    // Do not let synthetic test messages overwrite real device telemetry/firmware state
    if doc.get("synthetic").and_then(Value::as_bool) == Some(true) {
        return;
    }

    let Some(device_id) = doc.get("device_id").and_then(Value::as_str) else {
        return;
    };

    let mut map = devices.write().await;
    let entry = map
        .entry(device_id.to_string())
        .or_insert_with(|| json!({ "device_id": device_id }));

    if let Some(obj) = entry.as_object_mut() {
        if let Some(t) = doc.get("tenant") {
            obj.insert("tenant".to_string(), t.clone());
        }
        if let Some(fw) = doc.get("fw_version").filter(|v| !v.is_null()) {
            obj.insert("fw_version".to_string(), fw.clone());
        }
        if let Some(ts) = doc.get("effective_ts") {
            obj.insert("last_seen".to_string(), ts.clone());
        }
        if let Some(ms) = doc.get("received_at_ms") {
            obj.insert("last_seen_ms".to_string(), ms.clone());
        }
        if let Some(mode) = doc.get("mode") {
            obj.insert("mode".to_string(), mode.clone());
        }

        let payload = doc.get("payload").and_then(Value::as_object);
        match subtopic {
            Some("state/online") => {
                if let Some(p) = payload {
                    let status = p.get("status").and_then(Value::as_str).unwrap_or("unknown");
                    let alasan = p.get("alasan").and_then(Value::as_str).unwrap_or("");
                    let connection_state = match (status, alasan) {
                        ("online", _) => "online",
                        ("offline", "shutdown") => "offline_shutdown",
                        ("offline", "will") => "offline_lost",
                        _ => status,
                    };
                    obj.insert("connection_state".to_string(), json!(connection_state));
                    obj.insert("last_state_reason".to_string(), json!(alasan));
                    if let Some(slot) = p.get("slot_aktif") {
                        obj.insert("slot_aktif".to_string(), slot.clone());
                    }
                }
            }
            Some("ota/status") => {
                if let Some(p) = payload {
                    obj.insert("ota_state".to_string(), p.get("state").cloned().unwrap_or(Value::Null));
                    obj.insert(
                        "ota_campaign_id".to_string(),
                        p.get("campaign_id").cloned().unwrap_or(Value::Null),
                    );
                    obj.insert(
                        "ota_chunk_diterima".to_string(),
                        p.get("chunk_diterima").cloned().unwrap_or(Value::Null),
                    );
                    obj.insert(
                        "ota_chunk_total".to_string(),
                        p.get("chunk_total").cloned().unwrap_or(Value::Null),
                    );
                    obj.insert(
                        "ota_updated_at_ms".to_string(),
                        doc.get("received_at_ms").cloned().unwrap_or(Value::Null),
                    );
                }
            }
            Some("telemetry/health") => {
                if let Some(p) = payload {
                    if let Some(v) = p.get("heap_bebas_byte") {
                        obj.insert("heap_bebas_byte".to_string(), v.clone());
                    }
                    if let Some(v) = p.get("rssi_dbm") {
                        obj.insert("rssi_dbm".to_string(), v.clone());
                    }
                    if let Some(v) = p.get("reconnect_count") {
                        obj.insert("reconnect_count".to_string(), v.clone());
                    }
                    if let Some(v) = p.get("publish_gagal_count") {
                        obj.insert("publish_gagal_count".to_string(), v.clone());
                    }
                    if let Some(v) = p.get("slot_aktif") {
                        obj.insert("slot_aktif".to_string(), v.clone());
                    }
                }
                if !obj.contains_key("connection_state") {
                    obj.insert("connection_state".to_string(), json!("online"));
                }
            }
            _ => {
                // Any telemetry/legacy message implies the device is reachable unless marked offline
                if !obj.contains_key("connection_state") {
                    obj.insert("connection_state".to_string(), json!("online"));
                }
            }
        }
    }
}

async fn database_writer(
    cosmos: CosmosClient,
    mut receiver: mpsc::Receiver<WriteJob>,
    pending_messages: Arc<AtomicUsize>,
    counters: Arc<IngestionCounters>,
) {
    while let Some(job) = receiver.recv().await {
        let doc_id = job
            .doc
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();

        loop {
            match cosmos.insert_document(&job.doc).await {
                Ok(()) => {
                    pending_messages.fetch_sub(1, Ordering::Relaxed);
                    if job.is_dead_letter {
                        counters.rejected.fetch_add(1, Ordering::Relaxed);
                        println!("Muatan ditolak tercatat ke surat mati Cosmos DB: {doc_id}");
                    } else {
                        counters.accepted.fetch_add(1, Ordering::Relaxed);
                        println!("Pesan tersimpan ke Azure Cosmos DB: {doc_id}");
                    }
                    break;
                }
                Err(CosmosError::Conflict) if job.is_qos1_dedup => {
                    pending_messages.fetch_sub(1, Ordering::Relaxed);
                    counters.duplicates.fetch_add(1, Ordering::Relaxed);
                    println!("Duplikat QoS 1 dibuang oleh Cosmos DB (409 Conflict): {doc_id}");
                    break;
                }
                Err(CosmosError::Conflict) => {
                    pending_messages.fetch_sub(1, Ordering::Relaxed);
                    eprintln!("Cosmos DB 409 Conflict pada dokumen non-dedup: {doc_id}");
                    if job.is_dead_letter {
                        counters.rejected.fetch_add(1, Ordering::Relaxed);
                    }
                    break;
                }
                Err(CosmosError::Http { status, body })
                    if status.is_client_error() && status.as_u16() != 429 && status.as_u16() != 408 =>
                {
                    pending_messages.fetch_sub(1, Ordering::Relaxed);
                    eprintln!(
                        "Dokumen {doc_id} ditolak permanen oleh Cosmos DB (HTTP {status}): {body}"
                    );
                    if job.is_dead_letter {
                        counters.rejected.fetch_add(1, Ordering::Relaxed);
                    }
                    break;
                }
                Err(error) => {
                    eprintln!("Gagal menyimpan dokumen {doc_id} ke Cosmos DB: {error}");
                    eprintln!("Mencoba kembali dalam 2 detik...");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
    }
}

async fn serve_static_asset(rel_path: &str, content_type: &'static str) -> Response<Body> {
    let base_dir = env::var("DASHBOARD_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/..")));
    let full_path = base_dir.join(rel_path);

    match std::fs::read(&full_path) {
        Ok(bytes) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type)
            .header(header::CACHE_CONTROL, "no-store")
            .header("X-Content-Type-Options", "nosniff")
            .body(Body::from(bytes))
            .unwrap_or_else(|_| Response::new(Body::empty())),
        Err(_) => Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::from("File tidak ditemukan."))
            .unwrap_or_else(|_| Response::new(Body::empty())),
    }
}

async fn index_page() -> Response<Body> {
    serve_static_asset("index.html", "text/html; charset=utf-8").await
}
async fn styles_css() -> Response<Body> {
    serve_static_asset("styles.css", "text/css; charset=utf-8").await
}
async fn data_js() -> Response<Body> {
    serve_static_asset("data.js", "text/javascript; charset=utf-8").await
}
async fn app_js() -> Response<Body> {
    serve_static_asset("app.js", "text/javascript; charset=utf-8").await
}
async fn ota_js() -> Response<Body> {
    serve_static_asset("ota.js", "text/javascript; charset=utf-8").await
}
async fn platform5c_js() -> Response<Body> {
    serve_static_asset("platform5c.js", "text/javascript; charset=utf-8").await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    // Load backend/.env if present (do not fail if variables are supplied by environment)
    let _ = dotenvy::from_path(concat!(env!("CARGO_MANIFEST_DIR"), "/.env"));

    let host = env::var("MQTT_HOST")?;
    let port: u16 = env::var("MQTT_PORT")
        .unwrap_or_else(|_| "8883".to_string())
        .parse()?;
    let username = env::var("MQTT_USERNAME")?;
    let password = env::var("MQTT_PASSWORD")?;
    let legacy_topic = env::var("MQTT_TOPIC").unwrap_or_default();
    let use_tls = env::var("MQTT_TLS")
        .map(|v| v != "false" && v != "0")
        .unwrap_or(port == 8883);
    let max_payload_bytes: usize = env::var("MAX_PAYLOAD_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_MAX_PAYLOAD_BYTES);
    let backend_port: u16 = env::var("PORT")
        .or_else(|_| env::var("BACKEND_PORT"))
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3000);
    let bind_host = env::var("BIND_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());

    // Verify Azure Cosmos DB before starting MQTT ingestion
    let cosmos = CosmosClient::from_env()?;
    cosmos.verify_connection().await.map_err(|e| {
        eprintln!("Gagal terhubung ke Azure Cosmos DB. Periksa COSMOS_ENDPOINT, COSMOS_KEY, COSMOS_DATABASE, dan COSMOS_CONTAINER di backend/.env.");
        e
    })?;
    println!(
        "Azure Cosmos DB terhubung: database='{}', container='{}'",
        cosmos.database, cosmos.container
    );

    let session_id = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_nanos()
        .to_string();

    let mut options = MqttOptions::new(format!("enose-5c-{session_id}"), host.clone(), port);
    options.set_credentials(username, password);
    options.set_keep_alive(Duration::from_secs(30));
    if use_tls {
        options.set_transport(Transport::tls_with_config(TlsConfiguration::Native));
    }

    let (client, mut eventloop) = AsyncClient::new(options, 32);
    let mqtt = Arc::new(RwLock::new(MqttStatus::default()));
    let pending_messages = Arc::new(AtomicUsize::new(0));
    let counters = Arc::new(IngestionCounters::default());
    let devices = Arc::new(RwLock::new(HashMap::new()));
    let ota_tracker = OtaTracker::default();

    let state = AppState {
        mqtt: mqtt.clone(),
        mqtt_client: client.clone(),
        cosmos: cosmos.clone(),
        ota_tracker: ota_tracker.clone(),
        pending_messages: pending_messages.clone(),
        counters: counters.clone(),
        devices: devices.clone(),
    };

    let app = Router::new()
        .route("/", get(index_page))
        .route("/index.html", get(index_page))
        .route("/styles.css", get(styles_css))
        .route("/data.js", get(data_js))
        .route("/app.js", get(app_js))
        .route("/ota.js", get(ota_js))
        .route("/platform5c.js", get(platform5c_js))
        .route("/api/telemetry", get(telemetry))
        .route("/api/health", get(health))
        .route("/api/devices", get(list_devices))
        .route("/api/dead-letters", get(list_dead_letters))
        .route("/api/alarms", get(list_alarms))
        .route("/api/ota/status", get(list_ota_status))
        .route("/api/ota/campaign", post(trigger_ota_campaign))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let bind_addr = format!("{bind_host}:{backend_port}");
    let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
    let (sender, receiver) = mpsc::channel::<WriteJob>(QUEUE_CAPACITY);
    let mut writer_task = tokio::spawn(database_writer(
        cosmos.clone(),
        receiver,
        pending_messages.clone(),
        counters.clone(),
    ));

    println!("Dashboard & API aktif: http://{bind_addr}/");
    println!("Menghubungkan backend 5C ke EMQX Cloud ({host}:{port}, tls={use_tls})...");

    let mut subscribe_topics = vec![
        ("iot5/+/+/telemetry/#".to_string(), QoS::AtLeastOnce),
        ("iot5/+/+/event/#".to_string(), QoS::AtLeastOnce),
        ("iot5/+/+/ota/status".to_string(), QoS::AtLeastOnce),
        ("iot5/+/+/ota/ack".to_string(), QoS::AtLeastOnce),
        ("iot5/+/+/state/#".to_string(), QoS::AtLeastOnce),
    ];
    let trimmed_legacy = legacy_topic.trim();
    if !trimmed_legacy.is_empty() && !trimmed_legacy.starts_with("iot5/") {
        subscribe_topics.push((trimmed_legacy.to_string(), QoS::AtLeastOnce));
    }

    let mqtt_pending = pending_messages.clone();
    let mqtt_counters = counters.clone();
    let mqtt_devices = devices.clone();
    let mqtt_ota_tracker = ota_tracker.clone();
    let mqtt_task = tokio::spawn(async move {
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    {
                        let mut status = mqtt.write().await;
                        status.connected = true;
                        status.subscribed = false;
                    }
                    println!("Terhubung ke EMQX Cloud.");

                    for (topic_filter, qos) in &subscribe_topics {
                        if let Err(error) = client.subscribe(topic_filter.clone(), *qos).await {
                            eprintln!("Gagal subscribe '{topic_filter}': {error}");
                        }
                    }
                }
                Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                    let accepted = !ack.return_codes.is_empty()
                        && !ack
                            .return_codes
                            .iter()
                            .any(|code| matches!(code, SubscribeReasonCode::Failure));

                    if accepted {
                        mqtt.write().await.subscribed = true;
                        println!("Subscribe EMQX Cloud aktif.");
                    } else {
                        eprintln!("Sebagian subscribe ditolak oleh broker. Periksa ACL EMQX.");
                    }
                }
                Ok(Event::Incoming(Incoming::Publish(message))) => {
                    mqtt_counters.received.fetch_add(1, Ordering::Relaxed);
                    let received_at_ms = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as i64;

                    let job = match validate_message(
                        &message.topic,
                        &message.payload,
                        received_at_ms,
                        max_payload_bytes,
                    ) {
                        ValidationOutcome::Accepted {
                            doc,
                            is_qos1_dedup,
                            contract_topic,
                            ..
                        } => {
                            let sub = contract_topic.as_ref().map(|c| c.full_subtopic());
                            if let Some(p) = doc.get("payload").and_then(Value::as_object) {
                                match sub.as_deref() {
                                    Some("ota/status") => {
                                        if let (Some(cid), Some(st)) = (
                                            p.get("campaign_id").and_then(Value::as_str),
                                            p.get("state").and_then(Value::as_str),
                                        ) {
                                            mqtt_ota_tracker.record_status(cid, st).await;
                                        }
                                    }
                                    Some("ota/ack") => {
                                        if let (Some(cid), Some(seq)) = (
                                            p.get("campaign_id").and_then(Value::as_str),
                                            p.get("seq").and_then(Value::as_u64),
                                        ) {
                                            let diterima = p
                                                .get("diterima")
                                                .and_then(Value::as_bool)
                                                .unwrap_or(true);
                                            let hash_ok = p
                                                .get("chunk_hash_cocok")
                                                .and_then(Value::as_bool)
                                                .unwrap_or(true);
                                            mqtt_ota_tracker
                                                .record_ack(cid, seq as usize, diterima && hash_ok)
                                                .await;
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            update_device_registry(&mqtt_devices, &doc, sub.as_deref()).await;
                            WriteJob {
                                doc,
                                is_qos1_dedup,
                                is_dead_letter: false,
                            }
                        }
                        ValidationOutcome::Rejected {
                            dead_letter_doc,
                            reason,
                        } => {
                            eprintln!(
                                "Muatan ditolak ({reason}) pada topik '{}', dikirim ke surat mati.",
                                message.topic
                            );
                            WriteJob {
                                doc: dead_letter_doc,
                                is_qos1_dedup: false,
                                is_dead_letter: true,
                            }
                        }
                    };

                    match sender.reserve().await {
                        Ok(permit) => {
                            mqtt_pending.fetch_add(1, Ordering::Relaxed);
                            permit.send(job);
                        }
                        Err(_) => {
                            eprintln!("Penulis database berhenti; penerimaan MQTT dihentikan.");
                            break;
                        }
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    {
                        let mut status = mqtt.write().await;
                        status.connected = false;
                        status.subscribed = false;
                    }
                    eprintln!("Koneksi EMQX Cloud bermasalah: {error}");
                    eprintln!("Mencoba kembali dalam 5 detik...");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }

        let mut status = mqtt.write().await;
        status.connected = false;
        status.subscribed = false;
    });

    let server_result = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("Gagal menunggu Ctrl+C: {error}");
            }
            println!("Menutup backend dan menyelesaikan antrean Cosmos DB...");
        })
        .await;

    mqtt_task.abort();
    let _ = mqtt_task.await;

    match tokio::time::timeout(Duration::from_secs(10), &mut writer_task).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => eprintln!("Penulis database berhenti: {error}"),
        Err(_) => {
            eprintln!(
                "Batas waktu penutupan tercapai. {} pesan dalam antrean belum dikonfirmasi tersimpan.",
                pending_messages.load(Ordering::Relaxed)
            );
            writer_task.abort();
            let _ = writer_task.await;
        }
    }

    server_result?;
    Ok(())
}
