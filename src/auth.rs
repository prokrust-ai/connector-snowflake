//! Keep credentials out of the serialized connection, source view and error details.
use std::path::{Component, Path, PathBuf};

use prokrust_connector_sdk::{Failure, Result, RuntimeSettings, provider_config, source_config};
use reqwest::header::HeaderValue;
use serde::{Deserialize, Serialize};
use tokio::{fs, io::AsyncReadExt};

use crate::{CONNECTION_SCHEMA, Snowflake, invalid_config};

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    pub(crate) account_host: String,
    pub(crate) warehouse: String,
    pub(crate) role: String,
    pub(crate) database: String,
    pub(crate) schemas: Vec<String>,
    pub(crate) expected_user: String,
    pub(crate) auth_mode: AuthMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    credentials_secret_ref: Option<SecretRef>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "camelCase")]
pub(crate) enum AuthMode {
    Federation,
    Token,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct SecretRef {
    name: String,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Policy {
    bindings: Vec<Binding>,
    audience: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    workspace: String,
    spec: Config,
}

impl Policy {
    pub(crate) fn admit(&self, workspace: &str, config: &Config) -> Result<()> {
        let schema: serde_json::Value =
            serde_json::from_str(CONNECTION_SCHEMA).map_err(|_| invalid_config())?;
        if workspace.is_empty()
            || !jsonschema::validator_for(&schema)
                .map_err(|_| invalid_config())?
                .is_valid(&serde_json::to_value(config).map_err(|_| invalid_config())?)
            || !self
                .bindings
                .iter()
                .any(|b| b.workspace == workspace && b.spec == *config)
            || (config.auth_mode == AuthMode::Federation
                && self.audience != format!("https://{}", config.account_host))
            || config.credentials_secret_ref.as_ref().is_some_and(|s| {
                s.name.starts_with("connector-")
                    || s.name.starts_with("prokrust-connector-runtime-artifact-")
                    || matches!(
                        s.name.as_str(),
                        "prokrust-connector-planner-tls" | "prokrust-connector-executor-tls"
                    )
            })
        {
            return Err(invalid_config());
        }
        Ok(())
    }
}

impl Snowflake {
    pub async fn from_environment() -> Result<Self> {
        let config: Config = source_config()?;
        let runtime: RuntimeSettings = serde_json::from_str(
            &std::env::var("PROKRUST_CONNECTOR_RUNTIME_JSON").map_err(|_| invalid_config())?,
        )
        .map_err(|_| invalid_config())?;
        provider_config::<Policy>()?.admit(&runtime.identity.connection.namespace, &config)?;
        let root = match config.auth_mode {
            AuthMode::Federation => "/var/run/prokrust/connector/source-identity",
            AuthMode::Token => "/etc/prokrust/connector/source",
        };
        let key: [u8; 32] = fs::read("/etc/prokrust/connector/pages/key")
            .await
            .map_err(|_| invalid_config())?
            .try_into()
            .map_err(|_| invalid_config())?;
        Self::new(config, PathBuf::from(root), &key)
    }
}

async fn field(directory: &Path, name: &str, max: usize) -> Result<String> {
    let path = directory.join(name);
    let meta = fs::symlink_metadata(&path).await.map_err(|_| invalid())?;
    if !meta.is_file() || meta.len() > (max + 2) as u64 {
        return Err(invalid());
    }
    let mut value = String::new();
    fs::File::open(path)
        .await
        .map_err(|_| invalid())?
        .take((max + 3) as u64)
        .read_to_string(&mut value)
        .await
        .map_err(|_| invalid())?;
    let value = value.trim_end_matches(['\n', '\r']);
    if value.is_empty() || value.len() > max {
        return Err(invalid());
    }
    Ok(value.to_owned())
}

pub(crate) async fn authorization(
    config: &Config,
    root: &Path,
) -> Result<(HeaderValue, &'static str)> {
    // Pin all fields to one kubelet projection generation. Reopen before every request.
    let link = root.join("..data");
    let generation = fs::read_link(&link).await.map_err(|_| invalid())?;
    if !matches!(generation.components().next(), Some(Component::Normal(name)) if name==generation.as_os_str())
    {
        return Err(invalid());
    }
    let path = root.join(&generation);
    if !fs::symlink_metadata(&path)
        .await
        .map_err(|_| invalid())?
        .is_dir()
    {
        return Err(invalid());
    }
    let (prefix, kind) = match config.auth_mode {
        AuthMode::Federation => ("WIF.OIDC.", "WORKLOAD_IDENTITY_FEDERATION"),
        AuthMode::Token => {
            for (name, expected) in [
                ("accountHost", &config.account_host),
                ("expectedUser", &config.expected_user),
                ("role", &config.role),
            ] {
                if field(&path, name, 255).await? != *expected {
                    return Err(invalid());
                }
            }
            ("", "PROGRAMMATIC_ACCESS_TOKEN")
        }
    };
    let token = field(&path, "token", 16384).await?;
    if !token
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"-._~+/=".contains(&b))
        || fs::read_link(&link).await.map_err(|_| invalid())? != generation
    {
        return Err(invalid());
    }
    let mut value =
        HeaderValue::from_str(&format!("Bearer {prefix}{token}")).map_err(|_| invalid())?;
    value.set_sensitive(true);
    Ok((value, kind))
}

fn invalid() -> Failure {
    Failure::denied(
        "Snowflake source credential projection is invalid or outside its allowed scope",
    )
}
