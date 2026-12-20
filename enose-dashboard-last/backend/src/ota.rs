use crate::cosmos::CosmosClient;
use crate::validation::SUPPORTED_SCHEMA_VERSION;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::Utc;
use rumqttc::{AsyncClient, QoS};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::{Notify, RwLock};
use uuid::Uuid;

#[derive(Clone, Default)]
pub struct OtaTracker {
    /// campaign_id -> latest state string (e.g., "OFFERED", "DOWNLOADING", "FAILED")
    pub states: Arc<RwLock<HashMap<String, String>>>,
    /// (campaign_id, seq) -> accepted (true if received & chunk_hash_cocok)
    pub acks: Arc<RwLock<HashMap<(String, usize), bool>>>,
    pub notify: Arc<Notify>,
}

impl OtaTracker {
    pub async fn record_status(&self, campaign_id: &str, state: &str) {
        self.states
            .write()
            .await
            .insert(campaign_id.to_string(), state.to_string());
        self.notify.notify_waiters();
    }

    pub async fn record_ack(&self, campaign_id: &str, seq: usize, ok: bool) {
        self.acks
            .write()
            .await
            .insert((campaign_id.to_string(), seq), ok);
        self.notify.notify_waiters();
    }

    pub async fn current_state(&self, campaign_id: &str) -> Option<String> {
        self.states.read().await.get(campaign_id).cloned()
    }

    pub async fn has_ack(&self, campaign_id: &str, seq: usize) -> Option<bool> {
        self.acks
            .read()
            .await
            .get(&(campaign_id.to_string(), seq))
            .copied()
    }
}

pub struct OtaCampaignParams {
    pub tenant: String,
    pub device_id: String,
    pub fw_version: String,
    pub fw_version_code: u64,
    pub min_fw_version_code: u64,
    pub allow_downgrade: bool,
    pub chunk_size_byte: usize,
    pub timeout_unduh_s: u64,
    pub timeout_self_test_s: u64,
    pub chunk_delay_ms: u64,
    pub corrupt_hash: bool,
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn flip_last_hex(hash: &str) -> String {
    let mut chars: Vec<char> = hash.chars().collect();
    if let Some(last) = chars.last_mut() {
        *last = if *last == '0' { '1' } else { '0' };
    }
    chars.into_iter().collect()
}

pub async fn start_ota_campaign(
    mqtt_client: AsyncClient,
    cosmos: CosmosClient,
    tracker: OtaTracker,
    binary: Vec<u8>,
    params: OtaCampaignParams,
) -> Result<Value, String> {
    if binary.is_empty() {
        return Err("Berkas firmware kosong.".to_string());
    }
    if params.chunk_size_byte < 64 || params.chunk_size_byte > 2048 {
        return Err("chunk_size_byte harus antara 64 dan 2048 byte.".to_string());
    }

    let real_sha256 = sha256_hex(&binary);
    let fw_sha256 = if params.corrupt_hash {
        flip_last_hex(&real_sha256)
    } else {
        real_sha256.clone()
    };
    let fw_size_byte = binary.len();
    let chunk_count = binary.chunks(params.chunk_size_byte).len();
    let campaign_id = format!("ota-{}", &Uuid::new_v4().to_string()[..8]);
    let ts = Utc::now().to_rfc3339();

    let manifest = json!({
        "schema_version": SUPPORTED_SCHEMA_VERSION,
        "campaign_id": campaign_id,
        "device_id": params.device_id,
        "ts": ts,
        "fw_version": params.fw_version,
        "fw_version_code": params.fw_version_code,
        "fw_sha256": fw_sha256,
        "fw_size_byte": fw_size_byte,
        "chunk_size_byte": params.chunk_size_byte,
        "chunk_count": chunk_count,
        "chunk_encoding": "base64",
        "min_fw_version_code": params.min_fw_version_code,
        "allow_downgrade": params.allow_downgrade,
        "timeout_unduh_s": params.timeout_unduh_s,
        "timeout_self_test_s": params.timeout_self_test_s
    });

    let offer_topic = format!("iot5/{}/{}/ota/offer", params.tenant, params.device_id);
    let chunk_topic = format!("iot5/{}/{}/ota/chunk", params.tenant, params.device_id);

    let offer_bytes = serde_json::to_vec(&manifest).map_err(|e| e.to_string())?;
    mqtt_client
        .publish(&offer_topic, QoS::AtLeastOnce, false, offer_bytes)
        .await
        .map_err(|e| format!("Gagal menerbitkan ota/offer: {e}"))?;

    let campaign_doc = json!({
        "id": format!("campaign__{campaign_id}"),
        "doc_type": "ota_campaign",
        "campaign_id": campaign_id,
        "tenant": params.tenant,
        "device_id": params.device_id,
        "fw_version": params.fw_version,
        "fw_version_code": params.fw_version_code,
        "fw_sha256": fw_sha256,
        "real_sha256": real_sha256,
        "negative_test_corrupt_hash": params.corrupt_hash,
        "fw_size_byte": fw_size_byte,
        "chunk_count": chunk_count,
        "started_at": ts,
        "received_at_ms": Utc::now().timestamp_millis(),
        "manifest": manifest
    });

    if let Err(err) = cosmos.upsert_document(&campaign_doc).await {
        eprintln!("Peringatan: gagal mencatat kampanye OTA ke Cosmos DB: {err}");
    }

    let chunk_size = params.chunk_size_byte;
    let delay_ms = params.chunk_delay_ms.max(150);
    let device_id = params.device_id.clone();
    let cid = campaign_id.clone();

    tokio::spawn(async move {
        // 1. Wait until device reports DOWNLOADING (or at least 2s, max 5s) before sending seq=0
        let min_wait = tokio::time::sleep(Duration::from_secs(2));
        tokio::pin!(min_wait);
        let max_wait = tokio::time::sleep(Duration::from_secs(5));
        tokio::pin!(max_wait);

        let mut min_elapsed = false;
        loop {
            if let Some(st) = tracker.current_state(&cid).await {
                if st == "FAILED" || st == "ROLLED_BACK" {
                    println!("Kampanye {cid} ditolak/gagal sebelum chunk dikirim (state={st}).");
                    return;
                }
                if st == "DOWNLOADING" {
                    break;
                }
            }
            tokio::select! {
                _ = &mut min_wait, if !min_elapsed => {
                    min_elapsed = true;
                    if tracker.current_state(&cid).await.is_none() {
                        // Continue waiting up to max_wait in case DOWNLOADING arrives shortly
                    }
                }
                _ = &mut max_wait => {
                    println!("Kampanye {cid}: timeout menunggu status DOWNLOADING (5s), mulai kirim chunk seq=0.");
                    break;
                }
                _ = tracker.notify.notified() => {}
            }
        }

        // 2. Send each chunk with QoS 1, wait for ota/ack (up to 1.5s) + retry up to 3x, and 150-250ms pacing
        for (seq, chunk) in binary.chunks(chunk_size).enumerate() {
            if let Some(st) = tracker.current_state(&cid).await {
                if st == "FAILED" || st == "ROLLED_BACK" {
                    println!("Kampanye {cid} dihentikan pada seq={seq} karena perangkat {st}.");
                    return;
                }
            }

            let chunk_hash = sha256_hex(chunk);
            let payload = json!({
                "schema_version": SUPPORTED_SCHEMA_VERSION,
                "campaign_id": cid,
                "device_id": device_id,
                "seq": seq,
                "total": chunk_count,
                "data": STANDARD.encode(chunk),
                "chunk_sha256": chunk_hash
            });

            let Ok(bytes) = serde_json::to_vec(&payload) else {
                break;
            };

            let mut acked = false;
            for attempt in 1..=3 {
                if let Err(err) = mqtt_client
                    .publish(&chunk_topic, QoS::AtLeastOnce, false, bytes.clone())
                    .await
                {
                    eprintln!("Gagal mengirim chunk {seq}/{chunk_count} kampanye {cid} (percobaan {attempt}): {err}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }

                // Wait for ota/ack for (cid, seq) up to 1500 ms
                let ack_deadline = tokio::time::sleep(Duration::from_millis(1500));
                tokio::pin!(ack_deadline);
                loop {
                    if let Some(ok) = tracker.has_ack(&cid, seq).await {
                        if ok {
                            acked = true;
                            break;
                        } else {
                            // Hash mismatch reported by device, retry immediately
                            break;
                        }
                    }
                    tokio::select! {
                        _ = &mut ack_deadline => break,
                        _ = tracker.notify.notified() => {}
                    }
                }
                if acked {
                    break;
                }
            }

            if !acked {
                println!("Kampanye {cid}: chunk seq={seq} belum mendapat ota/ack setelah 3 percobaan, lanjut ke berikutnya.");
            }

            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        println!("Pengiriman potongan OTA selesai untuk kampanye {cid} ({chunk_count} potongan).");
    });

    Ok(campaign_doc)
}
