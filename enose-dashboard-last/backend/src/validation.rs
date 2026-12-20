use crate::cosmos::sanitize_cosmos_id;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

pub const SUPPORTED_SCHEMA_VERSION: &str = "1.0";
pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractTopic {
    pub tenant: String,
    pub device_id: String,
    pub category: String,
    pub subtopic: String,
}

impl ContractTopic {
    pub fn full_subtopic(&self) -> String {
        format!("{}/{}", self.category, self.subtopic)
    }
}

/// Parse `iot5/{tenant}/{device_id}/{kategori}/{subtopik}`
pub fn parse_contract_topic(topic: &str) -> Option<ContractTopic> {
    let parts: Vec<&str> = topic.split('/').collect();
    if parts.len() != 5 || parts[0] != "iot5" {
        return None;
    }
    let tenant = parts[1];
    let device_id = parts[2];
    let category = parts[3];
    let subtopic = parts[4];

    if tenant.is_empty() || device_id.is_empty() || subtopic.is_empty() {
        return None;
    }
    if !matches!(category, "telemetry" | "event" | "ota" | "state") {
        return None;
    }

    Some(ContractTopic {
        tenant: tenant.to_string(),
        device_id: device_id.to_string(),
        category: category.to_string(),
        subtopic: subtopic.to_string(),
    })
}

pub enum ValidationOutcome {
    Accepted {
        doc: Value,
        is_qos1_dedup: bool,
        contract_topic: Option<ContractTopic>,
    },
    Rejected {
        dead_letter_doc: Value,
        reason: String,
    },
}

fn build_dead_letter(
    topic: &str,
    raw_bytes: &[u8],
    reason: &str,
    received_at_ms: i64,
    received_iso: &str,
) -> Value {
    let raw_text = String::from_utf8_lossy(raw_bytes);
    // Truncate extremely large raw payloads only if they exceed 16 KiB so Cosmos DB write never fails
    let truncated_raw: String = raw_text.chars().take(16_384).collect();
    let id = format!("dlq-{received_at_ms}-{}", Uuid::new_v4());
    let device_id = parse_contract_topic(topic)
        .map(|c| c.device_id)
        .unwrap_or_else(|| "dead_letter".to_string());

    json!({
        "id": id,
        "msg_id": id,
        "doc_type": "dead_letter",
        "device_id": device_id,
        "topic": topic,
        "reason": reason,
        "expected_schema_version": SUPPORTED_SCHEMA_VERSION,
        "received_at_ms": received_at_ms,
        "received_at": received_iso,
        "payload_size_bytes": raw_bytes.len(),
        "raw_payload": truncated_raw
    })
}

fn require_str<'a>(obj: &'a serde_json::Map<String, Value>, field: &str) -> Result<&'a str, String> {
    match obj.get(field) {
        None | Some(Value::Null) => Err(format!("medan_hilang:{field}")),
        Some(Value::String(s)) if !s.trim().is_empty() => Ok(s.as_str()),
        Some(Value::String(_)) => Err(format!("medan_hilang:{field}")),
        Some(_) => Err(format!("tipe_salah:{field}")),
    }
}

fn require_bool(obj: &serde_json::Map<String, Value>, field: &str) -> Result<bool, String> {
    match obj.get(field) {
        None | Some(Value::Null) => Err(format!("medan_hilang:{field}")),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(format!("tipe_salah:{field}")),
    }
}

fn require_u64(obj: &serde_json::Map<String, Value>, field: &str) -> Result<u64, String> {
    match obj.get(field) {
        None | Some(Value::Null) => Err(format!("medan_hilang:{field}")),
        Some(Value::Number(n)) => n
            .as_u64()
            .ok_or_else(|| format!("tipe_salah:{field}")),
        Some(_) => Err(format!("tipe_salah:{field}")),
    }
}

fn check_out_of_range(subtopic: &str, obj: &serde_json::Map<String, Value>) -> bool {
    match subtopic {
        "telemetry/raw" => {
            if let Some(Value::Array(arr)) = obj.get("resistansi_kohm") {
                if arr.iter().any(|v| v.as_f64().map(|x| !x.is_finite() || x < 0.0 || x > 1e7).unwrap_or(false)) {
                    return true;
                }
            }
            if let Some(Value::Array(arr)) = obj.get("nilai_adc") {
                if arr.iter().any(|v| v.as_i64().map(|x| x < -32768 || x > 65535).unwrap_or(false)) {
                    return true;
                }
            }
            false
        }
        "telemetry/inference" => {
            if let Some(Value::Number(n)) = obj.get("latensi_inferensi_us") {
                if n.as_f64().map(|x| x < 0.0 || x > 60_000_000.0).unwrap_or(false) {
                    return true;
                }
            }
            if let Some(Value::Array(arr)) = obj.get("skor") {
                if arr.iter().any(|v| v.as_f64().map(|x| !x.is_finite() || x < -100.0 || x > 100.0).unwrap_or(false)) {
                    return true;
                }
            }
            false
        }
        _ => false,
    }
}

/// Validate an incoming MQTT message against Lampiran A.4 (or legacy topic compatibility).
pub fn validate_message(
    topic: &str,
    raw_bytes: &[u8],
    received_at_ms: i64,
    max_payload_bytes: usize,
) -> ValidationOutcome {
    let received_iso = DateTime::<Utc>::from_timestamp_millis(received_at_ms)
        .unwrap_or_else(Utc::now)
        .to_rfc3339();

    // V6: Payload size check
    if raw_bytes.len() > max_payload_bytes {
        let dead_letter_doc =
            build_dead_letter(topic, raw_bytes, "terlalu_besar", received_at_ms, &received_iso);
        return ValidationOutcome::Rejected {
            dead_letter_doc,
            reason: "terlalu_besar".to_string(),
        };
    }

    // V1: Valid JSON object check
    let parsed: Value = match serde_json::from_slice::<Value>(raw_bytes) {
        Ok(val) if val.is_object() => val,
        _ => {
            let dead_letter_doc =
                build_dead_letter(topic, raw_bytes, "json_tidak_sah", received_at_ms, &received_iso);
            return ValidationOutcome::Rejected {
                dead_letter_doc,
                reason: "json_tidak_sah".to_string(),
            };
        }
    };

    let Some(contract) = parse_contract_topic(topic) else {
        // Any topic under iot5/ that fails contract structure is rejected to dead-letter
        if topic.starts_with("iot5/") {
            let reason = "topik_tidak_sah".to_string();
            let dead_letter_doc =
                build_dead_letter(topic, raw_bytes, &reason, received_at_ms, &received_iso);
            return ValidationOutcome::Rejected {
                dead_letter_doc,
                reason,
            };
        }

        // Legacy topic compatibility (non-iot5/ topic from .env)
        let device_id = parsed
            .get("device_id")
            .and_then(Value::as_str)
            .unwrap_or("legacy-device")
            .to_string();
        let synthetic = parsed
            .get("synthetic")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let mode = parsed
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or("live")
            .to_string();
        let schema_version = parsed
            .get("schema_version")
            .and_then(Value::as_str)
            .unwrap_or("legacy")
            .to_string();
        let fw_version = parsed
            .get("fw_version")
            .or_else(|| parsed.get("current_fw_version"))
            .and_then(Value::as_str)
            .map(str::to_string);

        let id = format!("legacy-{received_at_ms}-{}", Uuid::new_v4());
        let doc = json!({
            "id": id,
            "doc_type": "telemetry",
            "legacy_topic": true,
            "topic": topic,
            "device_id": device_id,
            "schema_version": schema_version,
            "mode": mode,
            "synthetic": synthetic,
            "fw_version": fw_version,
            "received_at_ms": received_at_ms,
            "received_at": received_iso,
            "effective_ts": received_iso,
            "payload": parsed
        });

        return ValidationOutcome::Accepted {
            doc,
            is_qos1_dedup: false,
            contract_topic: None,
        };
    };

    let obj = parsed.as_object().expect("checked is_object");

    // V2: schema_version
    let schema_version = match require_str(obj, "schema_version") {
        Ok(v) => v,
        Err(reason) => {
            let dead_letter_doc =
                build_dead_letter(topic, raw_bytes, &reason, received_at_ms, &received_iso);
            return ValidationOutcome::Rejected {
                dead_letter_doc,
                reason,
            };
        }
    };

    if schema_version != SUPPORTED_SCHEMA_VERSION {
        let reason = "versi_tidak_dikenal".to_string();
        let dead_letter_doc =
            build_dead_letter(topic, raw_bytes, &reason, received_at_ms, &received_iso);
        return ValidationOutcome::Rejected {
            dead_letter_doc,
            reason,
        };
    }

    // V3 & V4: Common required fields (Tabel A.3)
    let checks: Result<(&str, &str, &str, bool, u64, &str, &str, bool), String> = (|| {
        let device_id = require_str(obj, "device_id")?;
        let msg_id = require_str(obj, "msg_id")?;
        let ts = require_str(obj, "ts")?;
        // Validate ISO-8601 UTC format
        if DateTime::parse_from_rfc3339(ts).is_err() {
            return Err("tipe_salah:ts".to_string());
        }
        let ts_sync = require_bool(obj, "ts_sync")?;
        let uptime_ms = require_u64(obj, "uptime_ms")?;
        let fw_version = require_str(obj, "fw_version")?;
        let mode = require_str(obj, "mode")?;
        if !matches!(mode, "replay" | "live") {
            return Err("tipe_salah:mode".to_string());
        }
        let synthetic = require_bool(obj, "synthetic")?;
        Ok((
            device_id,
            msg_id,
            ts,
            ts_sync,
            uptime_ms,
            fw_version,
            mode,
            synthetic,
        ))
    })();

    let (device_id, msg_id, ts, ts_sync, uptime_ms, fw_version, mode, synthetic) = match checks {
        Ok(v) => v,
        Err(reason) => {
            let dead_letter_doc =
                build_dead_letter(topic, raw_bytes, &reason, received_at_ms, &received_iso);
            return ValidationOutcome::Rejected {
                dead_letter_doc,
                reason,
            };
        }
    };

    // V5: device_id in payload must match topic
    if device_id != contract.device_id {
        let reason = "id_tidak_cocok".to_string();
        let dead_letter_doc =
            build_dead_letter(topic, raw_bytes, &reason, received_at_ms, &received_iso);
        return ValidationOutcome::Rejected {
            dead_letter_doc,
            reason,
        };
    }

    let sub = contract.full_subtopic();

    // Subtopic-specific required fields
    let sub_check: Result<(), String> = (|| match sub.as_str() {
        "state/online" => {
            let status = require_str(obj, "status")?;
            if !matches!(status, "online" | "offline") {
                Err("tipe_salah:status".to_string())
            } else {
                Ok(())
            }
        }
        "ota/status" => {
            let _ = require_str(obj, "state")?;
            Ok(())
        }
        "event/alarm" => {
            let _ = require_str(obj, "jenis")?;
            let tingkat = require_str(obj, "tingkat")?;
            if !matches!(tingkat, "info" | "peringatan" | "kritis") {
                Err("tipe_salah:tingkat".to_string())
            } else {
                Ok(())
            }
        }
        _ => Ok(()),
    })();

    if let Err(reason) = sub_check {
        let dead_letter_doc =
            build_dead_letter(topic, raw_bytes, &reason, received_at_ms, &received_iso);
        return ValidationOutcome::Rejected {
            dead_letter_doc,
            reason,
        };
    }

    let effective_ts = if ts_sync {
        ts.to_string()
    } else {
        received_iso.clone()
    };

    let doc_type: &'static str = match sub.as_str() {
        "telemetry/inference" | "telemetry/raw" | "telemetry/health" => "telemetry",
        "event/alarm" => "alarm",
        "ota/status" | "ota/ack" => "ota_event",
        "state/online" => "device_state",
        _ => "telemetry",
    };

    // QoS 1 topics use deterministic document id `(device_id, msg_id)` so Cosmos DB
    // enforces uniqueness atomically (HTTP 409 Conflict on duplicate).
    let is_qos1_dedup = sub != "telemetry/raw";
    let doc_id = if is_qos1_dedup {
        sanitize_cosmos_id(&format!("msg__{device_id}__{msg_id}"))
    } else {
        sanitize_cosmos_id(&format!("raw__{device_id}__{received_at_ms}__{}", Uuid::new_v4()))
    };

    let di_luar_rentang = check_out_of_range(&sub, obj);

    let doc = json!({
        "id": doc_id,
        "doc_type": doc_type,
        "tenant": contract.tenant,
        "device_id": device_id,
        "category": contract.category,
        "subtopic": sub,
        "topic": topic,
        "msg_id": msg_id,
        "schema_version": schema_version,
        "ts": ts,
        "ts_sync": ts_sync,
        "effective_ts": effective_ts,
        "uptime_ms": uptime_ms,
        "fw_version": fw_version,
        "mode": mode,
        "synthetic": synthetic,
        "di_luar_rentang": di_luar_rentang,
        "received_at_ms": received_at_ms,
        "received_at": received_iso,
        "payload": parsed
    });

    ValidationOutcome::Accepted {
        doc,
        is_qos1_dedup,
        contract_topic: Some(contract),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_inference_payload() -> serde_json::Value {
        json!({
            "schema_version": "1.0",
            "device_id": "g01-b01",
            "msg_id": "g01-b01-000000001",
            "ts": "2027-01-15T08:30:00Z",
            "ts_sync": true,
            "uptime_ms": 1200,
            "fw_version": "1.0.0",
            "mode": "replay",
            "synthetic": false,
            "label": "etanol"
        })
    }

    #[test]
    fn test_t_ing_01_invalid_json() {
        let out = validate_message(
            "iot5/kel1/g01-b01/telemetry/inference",
            b"{invalid",
            1000,
            4096,
        );
        match out {
            ValidationOutcome::Rejected { reason, .. } => assert_eq!(reason, "json_tidak_sah"),
            _ => panic!("Expected Rejected"),
        }
    }

    #[test]
    fn test_t_ing_02_unknown_schema_version() {
        let mut p = valid_inference_payload();
        p["schema_version"] = json!("9.9");
        let bytes = serde_json::to_vec(&p).unwrap();
        let out = validate_message(
            "iot5/kel1/g01-b01/telemetry/inference",
            &bytes,
            1000,
            4096,
        );
        match out {
            ValidationOutcome::Rejected { reason, .. } => {
                assert_eq!(reason, "versi_tidak_dikenal")
            }
            _ => panic!("Expected Rejected"),
        }
    }

    #[test]
    fn test_t_ing_03_missing_required_field() {
        let mut p = valid_inference_payload();
        p.as_object_mut().unwrap().remove("msg_id");
        let bytes = serde_json::to_vec(&p).unwrap();
        let out = validate_message(
            "iot5/kel1/g01-b01/telemetry/inference",
            &bytes,
            1000,
            4096,
        );
        match out {
            ValidationOutcome::Rejected { reason, .. } => {
                assert_eq!(reason, "medan_hilang:msg_id")
            }
            _ => panic!("Expected Rejected"),
        }
    }

    #[test]
    fn test_t_ing_04_device_id_mismatch() {
        let p = valid_inference_payload();
        let bytes = serde_json::to_vec(&p).unwrap();
        let out = validate_message(
            "iot5/kel1/g01-b02/telemetry/inference",
            &bytes,
            1000,
            4096,
        );
        match out {
            ValidationOutcome::Rejected { reason, .. } => assert_eq!(reason, "id_tidak_cocok"),
            _ => panic!("Expected Rejected"),
        }
    }

    #[test]
    fn test_t_ing_05_payload_too_large() {
        let big = vec![b'a'; 5000];
        let out = validate_message(
            "iot5/kel1/g01-b01/telemetry/inference",
            &big,
            1000,
            4096,
        );
        match out {
            ValidationOutcome::Rejected { reason, .. } => assert_eq!(reason, "terlalu_besar"),
            _ => panic!("Expected Rejected"),
        }
    }

    #[test]
    fn test_valid_contract_message_and_deterministic_id() {
        let p = valid_inference_payload();
        let bytes = serde_json::to_vec(&p).unwrap();
        let out = validate_message(
            "iot5/kel1/g01-b01/telemetry/inference",
            &bytes,
            1000,
            4096,
        );
        match out {
            ValidationOutcome::Accepted {
                doc,
                is_qos1_dedup,
                ..
            } => {
                assert_eq!(doc["doc_type"], "telemetry");
                assert!(is_qos1_dedup);
                assert_eq!(doc["id"], "msg__g01-b01__g01-b01-000000001");
                assert_eq!(doc["synthetic"], false);
                assert_eq!(doc["mode"], "replay");
            }
            _ => panic!("Expected Accepted"),
        }
    }
}
