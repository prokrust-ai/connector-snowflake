//! Bounded, single-statement SQL API transport. Only follow local, validated handles.
use std::io::Read;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use flate2::read::MultiGzDecoder;
use prokrust_connector_sdk::{AttemptContext, Failure, Result, now};
use reqwest::{Client, Response, StatusCode, header, redirect};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::auth::{Config, authorization};
use crate::rows::{Column, Rows};
use crate::{changed, invalid_config, malformed};

const MAX_BODY: usize = 16 * 1024 * 1024;
const MAX_POLLS: usize = 90;
const MAX_ATTEMPTS: u32 = 3;

pub(crate) trait Meter: Sync {
    fn request(&self) -> Result<()>;
    fn bytes(&self, n: u64) -> Result<()>;
    fn seconds_left(&self) -> i64;
}

impl Meter for AttemptContext {
    fn request(&self) -> Result<()> {
        self.source_request()
    }
    fn bytes(&self, n: u64) -> Result<()> {
        self.source_bytes(n)
    }
    fn seconds_left(&self) -> i64 {
        self.budget().deadline.seconds - now().seconds
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ResultSet {
    pub statement_handle: String,
    pub created_on: i64,
    pub result_set_meta_data: Metadata,
    pub data: Rows,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Metadata {
    pub num_rows: u64,
    pub format: String,
    pub row_type: Vec<Column>,
    #[serde(default)]
    pub partition_info: Vec<PartitionInfo>,
}

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PartitionInfo {
    pub row_count: u64,
    pub uncompressed_size: u64,
}

impl ResultSet {
    pub(crate) fn validate(&mut self) -> Result<()> {
        let m = &mut self.result_set_meta_data;
        if m.num_rows == 0 && m.partition_info.is_empty() {
            m.partition_info.push(PartitionInfo {
                row_count: 0,
                uncompressed_size: 0,
            });
        }
        if !valid_handle(&self.statement_handle)
            || self.created_on <= 0
            || m.format != "jsonv2"
            || m.row_type.is_empty()
            || m.row_type.len() > 1024
            || m.partition_info.is_empty()
            || m.partition_info.len() > 1024
            || m.partition_info
                .iter()
                .any(|p| p.uncompressed_size > MAX_BODY as u64)
            || m.partition_info
                .iter()
                .try_fold(0u64, |sum, p| sum.checked_add(p.row_count))
                != Some(m.num_rows)
            || self.data.len() as u64 != m.partition_info[0].row_count
            || self.data.iter().any(|row| row.len() != m.row_type.len())
        {
            return Err(malformed());
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pending {
    statement_handle: String,
}

enum Request<'a> {
    Submit(Uuid, &'a serde_json::Value),
    Get(&'a str, usize),
    Cancel(&'a str),
}

pub(crate) struct Api {
    pub config: Config,
    pub client: Client,
    root: PathBuf,
}

impl Api {
    pub(crate) fn new(config: Config, root: PathBuf) -> Result<Self> {
        let client = Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(25))
            .user_agent(concat!("ProkrustSnowflake/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|_| invalid_config())?;
        Ok(Self {
            config,
            client,
            root,
        })
    }

    async fn request(
        &self,
        req: Request<'_>,
        context: &dyn Meter,
    ) -> Result<(StatusCode, Vec<u8>)> {
        let endpoint = format!("https://{}/api/v2/statements", self.config.account_host);
        for attempt in 0..MAX_ATTEMPTS {
            let request = match req {
                Request::Submit(id, body) => {
                    let retry = if attempt == 0 { "" } else { "&retry=true" };
                    // json() sets Content-Type. Snowflake rejects duplicate values.
                    self.client
                        .post(format!("{endpoint}?async=true&requestId={id}{retry}"))
                        .json(body)
                }
                Request::Get(handle, index) => {
                    if !valid_handle(handle) {
                        return Err(changed());
                    }
                    let url = format!("{endpoint}/{handle}");
                    let url = if index == 0 {
                        url
                    } else {
                        format!("{url}?partition={index}")
                    };
                    self.client
                        .get(url)
                        .header(header::CONTENT_TYPE, "application/json")
                }
                Request::Cancel(handle) => {
                    if !valid_handle(handle) {
                        return Err(changed());
                    }
                    self.client
                        .post(format!("{endpoint}/{handle}/cancel"))
                        .header(header::CONTENT_TYPE, "application/json")
                }
            };
            let (value, kind) = authorization(&self.config, &self.root).await?;
            context.request()?;
            let result = request
                .header(header::AUTHORIZATION, value)
                .header("X-Snowflake-Authorization-Token-Type", kind)
                .header(header::ACCEPT, "application/json")
                .send()
                .await;
            let mut wait = Duration::ZERO;
            match result {
                Ok(response) => {
                    let status = response.status();
                    match status {
                        StatusCode::OK | StatusCode::ACCEPTED => {
                            match read(response, context).await {
                                Err(err) if err.reason() == "SOURCE_UNAVAILABLE" => {}
                                body => return Ok((status, body?)),
                            }
                        }
                        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                            return Err(Failure::denied("Snowflake denied access"));
                        }
                        StatusCode::NOT_FOUND | StatusCode::GONE => return Err(changed()),
                        StatusCode::TOO_MANY_REQUESTS
                        | StatusCode::REQUEST_TIMEOUT
                        | StatusCode::INTERNAL_SERVER_ERROR
                        | StatusCode::BAD_GATEWAY
                        | StatusCode::SERVICE_UNAVAILABLE
                        | StatusCode::GATEWAY_TIMEOUT => {
                            wait = retry_after(&response);
                        }
                        _ => {
                            return Err(Failure::invalid(
                                "SOURCE_REQUEST_REJECTED",
                                "Snowflake rejected the SQL API request",
                            ));
                        }
                    }
                }
                Err(e) if e.is_builder() => return Err(invalid_config()),
                Err(_) => {}
            }
            if wait > Duration::from_secs(5)
                || attempt + 1 == MAX_ATTEMPTS
                || matches!(req, Request::Cancel(_))
            {
                return Err(
                    unavailable().retryable(wait.as_millis().clamp(1000, u32::MAX as u128) as u32)
                );
            }
            let backoff = Duration::from_millis((250 << attempt) + rand::random_range(0..125));
            tokio::time::sleep(wait.max(backoff)).await;
        }
        Err(unavailable())
    }

    pub(crate) async fn execute(
        &self,
        statement: String,
        seconds: i64,
        context: &dyn Meter,
    ) -> Result<ResultSet> {
        let timeout = seconds.min(context.seconds_left().saturating_sub(1));
        if timeout <= 0 {
            return Err(unavailable());
        }
        let body = json!({"statement":statement,"database":self.config.database,
            "warehouse":self.config.warehouse,"role":self.config.role,"timeout":timeout});
        let (status, bytes) = self
            .request(Request::Submit(Uuid::new_v4(), &body), context)
            .await?;
        if status == StatusCode::OK {
            return result_set(&bytes, None);
        }
        let pending: Pending = serde_json::from_slice(&bytes).map_err(|_| malformed())?;
        let handle = &pending.statement_handle;
        if !valid_handle(handle) {
            return Err(malformed());
        }
        let answer = self.poll(handle, context).await;
        if answer.is_err() && context.seconds_left() > 1 {
            // Best effort only. Also set a server-side timeout for canceled SDK futures.
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                self.request(Request::Cancel(handle), context),
            )
            .await;
        }
        answer
    }

    async fn poll(&self, handle: &str, context: &dyn Meter) -> Result<ResultSet> {
        for i in 0..MAX_POLLS {
            if context.seconds_left() < 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(
                (200 << i.min(3)) + rand::random_range(0..100),
            ))
            .await;
            let (status, bytes) = self.request(Request::Get(handle, 0), context).await?;
            if status == StatusCode::OK {
                return result_set(&bytes, Some(handle));
            }
            let pending: Pending = serde_json::from_slice(&bytes).map_err(|_| malformed())?;
            if pending.statement_handle != handle {
                return Err(changed());
            }
        }
        Err(unavailable())
    }

    pub(crate) async fn replay(&self, handle: &str, context: &dyn Meter) -> Result<ResultSet> {
        let (status, bytes) = self.request(Request::Get(handle, 0), context).await?;
        if status != StatusCode::OK {
            return Err(changed());
        }
        result_set(&bytes, Some(handle))
    }

    pub(crate) async fn partition(
        &self,
        handle: &str,
        index: usize,
        context: &dyn Meter,
    ) -> Result<Rows> {
        if index == 0 {
            return Err(changed());
        }
        let (status, bytes) = self.request(Request::Get(handle, index), context).await?;
        if status != StatusCode::OK {
            return Err(changed());
        }
        #[derive(Deserialize)]
        struct Data {
            data: Rows,
        }
        match bytes.iter().find(|b| !b.is_ascii_whitespace()) {
            Some(b'[') => serde_json::from_slice(&bytes).map_err(|_| malformed()),
            Some(b'{') => Ok(serde_json::from_slice::<Data>(&bytes)
                .map_err(|_| malformed())?
                .data),
            _ => Err(malformed()),
        }
    }
}

fn result_set(bytes: &[u8], handle: Option<&str>) -> Result<ResultSet> {
    let mut parsed: ResultSet = serde_json::from_slice(bytes).map_err(|_| malformed())?;
    parsed.validate()?;
    if handle.is_some_and(|h| h != parsed.statement_handle) {
        return Err(changed());
    }
    Ok(parsed)
}

pub(crate) fn valid_handle(handle: &str) -> bool {
    handle.len() == 36 && Uuid::parse_str(handle).is_ok()
}

fn retry_after(response: &Response) -> Duration {
    let Some(value) = response
        .headers()
        .get(header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
    else {
        return Duration::ZERO;
    };
    if let Ok(seconds) = value.parse::<u64>() {
        return Duration::from_secs(seconds);
    }
    httpdate::parse_http_date(value)
        .ok()
        .and_then(|v| v.duration_since(SystemTime::now()).ok())
        .unwrap_or_default()
}

async fn read(mut response: Response, context: &dyn Meter) -> Result<Vec<u8>> {
    let zipped = match response.headers().get(header::CONTENT_ENCODING) {
        Some(h) if h == "gzip" => true,
        Some(h) if h != "identity" => return Err(malformed()),
        _ => false,
    };
    if response
        .content_length()
        .is_some_and(|n| n > MAX_BODY as u64)
    {
        return Err(malformed());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
        context.bytes(chunk.len() as u64)?;
        if body.len() + chunk.len() > MAX_BODY {
            return Err(malformed());
        }
        body.extend_from_slice(&chunk);
    }
    if zipped { decompress(&body) } else { Ok(body) }
}

fn decompress(body: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    MultiGzDecoder::new(body)
        .take((MAX_BODY + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| malformed())?;
    if bytes.len() > MAX_BODY {
        return Err(malformed());
    }
    Ok(bytes)
}

fn unavailable() -> Failure {
    Failure::unavailable(
        "SOURCE_UNAVAILABLE",
        "Snowflake SQL API temporarily unavailable",
    )
}
