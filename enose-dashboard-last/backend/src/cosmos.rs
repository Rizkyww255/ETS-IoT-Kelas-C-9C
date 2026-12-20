use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use sha2::Sha256;
use std::{env, error::Error, fmt, io, sync::Arc};
use tokio::sync::RwLock;

type HmacSha256 = Hmac<Sha256>;

const COSMOS_API_VERSION: &str = "2018-12-31";

#[derive(Clone)]
pub struct CosmosClient {
    http: Client,
    endpoint: String,
    master_key_bytes: Vec<u8>,
    pub database: String,
    pub container: String,
    partition_key_path: Arc<RwLock<String>>,
}

#[derive(Debug)]
pub enum CosmosError {
    Conflict,
    Http { status: StatusCode, body: String },
    Transport(reqwest::Error),
    Json(serde_json::Error),
}

impl fmt::Display for CosmosError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CosmosError::Conflict => write!(f, "Dokumen duplikat (409 Conflict)"),
            CosmosError::Http { status, body } => {
                write!(f, "Cosmos DB HTTP {status}: {body}")
            }
            CosmosError::Transport(err) => write!(f, "Kesalahan jaringan Cosmos DB: {err}"),
            CosmosError::Json(err) => write!(f, "Kesalahan JSON Cosmos DB: {err}"),
        }
    }
}

impl Error for CosmosError {}

impl From<reqwest::Error> for CosmosError {
    fn from(value: reqwest::Error) -> Self {
        CosmosError::Transport(value)
    }
}

impl From<serde_json::Error> for CosmosError {
    fn from(value: serde_json::Error) -> Self {
        CosmosError::Json(value)
    }
}

/// Sanitize a string so it is valid as a Cosmos DB document `id`
/// (Cosmos DB forbids `/`, `\`, `?`, and `#` in `id`).
pub fn sanitize_cosmos_id(raw: &str) -> String {
    raw.chars()
        .map(|ch| match ch {
            '/' | '\\' | '?' | '#' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect()
}

fn percent_encode_auth(input: &str) -> String {
    let mut out = String::with_capacity(input.len() * 2);
    for byte in input.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char);
            }
            b => {
                out.push('%');
                out.push_str(&format!("{b:02x}"));
            }
        }
    }
    out
}

impl CosmosClient {
    pub fn from_env() -> Result<Self, Box<dyn Error>> {
        let endpoint = env::var("COSMOS_ENDPOINT")
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Tambahkan COSMOS_ENDPOINT pada backend/.env (mis. https://enose-kelasc-dbbaru.documents.azure.com:443).",
                )
            })?
            .trim()
            .trim_end_matches('/')
            .to_string();

        if endpoint.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "COSMOS_ENDPOINT pada backend/.env masih kosong.",
            )
            .into());
        }

        let key_str = env::var("COSMOS_KEY").map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "Tambahkan COSMOS_KEY (Primary Key Azure Cosmos DB) pada backend/.env.",
            )
        })?;

        if key_str.trim().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "COSMOS_KEY pada backend/.env masih kosong.",
            )
            .into());
        }

        let master_key_bytes = STANDARD.decode(key_str.trim()).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("COSMOS_KEY bukan base64 yang valid: {e}"),
            )
        })?;

        let database = env::var("COSMOS_DATABASE").unwrap_or_else(|_| "enose_db".to_string());
        let container = env::var("COSMOS_CONTAINER").unwrap_or_else(|_| "telemetry".to_string());

        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(15))
            .build()?;

        Ok(Self {
            http,
            endpoint,
            master_key_bytes,
            database,
            container,
            partition_key_path: Arc::new(RwLock::new("/id".to_string())),
        })
    }

    fn resource_link(&self) -> String {
        format!("dbs/{}/colls/{}", self.database, self.container)
    }

    fn auth_header(&self, verb: &str, resource_type: &str, resource_link: &str) -> (String, String) {
        let now = Utc::now();
        // RFC 1123 GMT format required by Cosmos DB REST API
        let date_header = now.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
        let date_lower = date_header.to_lowercase();

        let string_to_sign = format!(
            "{}\n{}\n{}\n{}\n\n",
            verb.to_lowercase(),
            resource_type.to_lowercase(),
            resource_link,
            date_lower
        );

        let mut mac =
            HmacSha256::new_from_slice(&self.master_key_bytes).expect("HMAC accepts any key size");
        mac.update(string_to_sign.as_bytes());
        let sig = STANDARD.encode(mac.finalize().into_bytes());
        let auth = percent_encode_auth(&format!("type=master&ver=1.0&sig={sig}"));

        (date_header, auth)
    }

    /// Verify that the database and container exist and credentials are valid.
    pub async fn verify_connection(&self) -> Result<(), CosmosError> {
        let link = self.resource_link();
        let url = format!("{}/{}", self.endpoint, link);
        let (date, auth) = self.auth_header("GET", "colls", &link);

        let resp = self
            .http
            .get(&url)
            .header("Authorization", auth)
            .header("x-ms-date", date)
            .header("x-ms-version", COSMOS_API_VERSION)
            .send()
            .await?;

        if resp.status().is_success() {
            if let Ok(meta) = resp.json::<Value>().await {
                if let Some(pk) = meta
                    .pointer("/partitionKey/paths/0")
                    .and_then(Value::as_str)
                {
                    *self.partition_key_path.write().await = pk.to_string();
                    println!("Partition key container Cosmos DB terdeteksi: {pk}");
                }
            }
            Ok(())
        } else {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            Err(CosmosError::Http { status, body })
        }
    }

    async fn partition_key_header(&self, doc: &Value) -> Result<String, CosmosError> {
        let pk_path = self.partition_key_path.read().await.clone();
        let val = doc
            .pointer(&pk_path)
            .cloned()
            .unwrap_or_else(|| json!("unknown"));
        Ok(serde_json::to_string(&vec![val])?)
    }

    /// Insert a document with strict uniqueness on `id` (no upsert).
    /// Returns `Err(CosmosError::Conflict)` when a document with the same `id` already exists.
    pub async fn insert_document(&self, doc: &Value) -> Result<(), CosmosError> {
        let link = self.resource_link();
        let url = format!("{}/{}/docs", self.endpoint, link);
        let (date, auth) = self.auth_header("POST", "docs", &link);
        let pk_header = self.partition_key_header(doc).await?;

        let resp = self
            .http
            .post(&url)
            .header("Authorization", auth)
            .header("x-ms-date", date)
            .header("x-ms-version", COSMOS_API_VERSION)
            .header("x-ms-documentdb-partitionkey", pk_header)
            .header("Content-Type", "application/json")
            .json(doc)
            .send()
            .await?;

        let status = resp.status();
        if status.is_success() {
            Ok(())
        } else if status == StatusCode::CONFLICT {
            Err(CosmosError::Conflict)
        } else {
            let body = resp.text().await.unwrap_or_default();
            Err(CosmosError::Http { status, body })
        }
    }

    /// Upsert a document (useful for device state / OTA campaign records).
    pub async fn upsert_document(&self, doc: &Value) -> Result<(), CosmosError> {
        let link = self.resource_link();
        let url = format!("{}/{}/docs", self.endpoint, link);
        let (date, auth) = self.auth_header("POST", "docs", &link);
        let pk_header = self.partition_key_header(doc).await?;

        let resp = self
            .http
            .post(&url)
            .header("Authorization", auth)
            .header("x-ms-date", date)
            .header("x-ms-version", COSMOS_API_VERSION)
            .header("x-ms-documentdb-partitionkey", pk_header)
            .header("x-ms-documentdb-is-upsert", "true")
            .header("Content-Type", "application/json")
            .json(doc)
            .send()
            .await?;

        let status = resp.status();
        if status.is_success() {
            Ok(())
        } else {
            let body = resp.text().await.unwrap_or_default();
            Err(CosmosError::Http { status, body })
        }
    }

    /// Execute a cross-partition SQL query against the container (handles continuation tokens).
    /// Note: Avoid `TOP` and `ORDER BY` in cross-partition REST queries, as the Cosmos DB
    /// REST gateway rejects them; sort and limit in Rust instead.
    pub async fn query_documents(
        &self,
        query: &str,
        parameters: Vec<(&str, Value)>,
        page_size: usize,
    ) -> Result<Vec<Value>, CosmosError> {
        let link = self.resource_link();
        let url = format!("{}/{}/docs", self.endpoint, link);

        let params: Vec<Value> = parameters
            .into_iter()
            .map(|(name, value)| json!({ "name": name, "value": value }))
            .collect();

        let body = json!({
            "query": query,
            "parameters": params
        });

        let mut all_docs = Vec::new();
        let mut continuation: Option<String> = None;

        for _ in 0..20 {
            let (date, auth) = self.auth_header("POST", "docs", &link);
            let mut req = self
                .http
                .post(&url)
                .header("Authorization", auth)
                .header("x-ms-date", date)
                .header("x-ms-version", COSMOS_API_VERSION)
                .header("x-ms-documentdb-isquery", "true")
                .header("x-ms-documentdb-query-enablecrosspartition", "true")
                .header("x-ms-max-item-count", page_size.to_string())
                .header("Content-Type", "application/query+json")
                .json(&body);

            if let Some(ref token) = continuation {
                req = req.header("x-ms-continuation", token.as_str());
            }

            let resp = req.send().await?;
            let status = resp.status();
            if !status.is_success() {
                let body_text = resp.text().await.unwrap_or_default();
                return Err(CosmosError::Http {
                    status,
                    body: body_text,
                });
            }

            let next_token = resp
                .headers()
                .get("x-ms-continuation")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);

            let parsed: Value = resp.json().await?;
            if let Some(docs) = parsed.get("Documents").and_then(Value::as_array) {
                all_docs.extend(docs.iter().cloned());
            }

            match next_token {
                Some(t) if !t.is_empty() => continuation = Some(t),
                _ => break,
            }
        }

        Ok(all_docs)
    }
}
