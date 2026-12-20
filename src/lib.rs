mod api;
mod auth;
mod rows;
mod scan;

use std::collections::HashSet;
use std::path::PathBuf;

use async_trait::async_trait;
use bytes::Bytes;
use connectrpc::ErrorCode;
use prokrust_connector_sdk::wire::*;
use prokrust_connector_sdk::{
    AttemptContext, Failure, Result, SelectorSchemas, SourceDiscovery, make_selector,
};
use ring::hmac;
use serde::{Deserialize, Serialize};
use serde_json::json;

use api::{Api, Meter, ResultSet};
use auth::Config;

pub const CAPABILITIES: &[&str] = &[
    "atomic-source-snapshot",
    "browse",
    "inspect",
    "logical-rows",
    "probe",
    "source-byte-budget",
    "source-request-budget",
    "source-row-budget",
    "staged-byte-budget",
];
pub const SELECTOR_SCHEMA: &str = include_str!("../descriptor/selector-v1.json");
pub const CONNECTION_SCHEMA: &str = include_str!("../descriptor/connection-v1.json");

pub struct Snowflake {
    api: Api,
    snapshot_key: hmac::Key,
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Table {
    schema: String,
    table: String,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum Selection {
    Schema { schema: String },
    Table(Table),
}

fn invalid_identifier(s: &str) -> bool {
    s.len() > 255
        || !s
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        || !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$'))
}

fn quoted(s: &str) -> Result<String> {
    if invalid_identifier(s) {
        return Err(invalid_selection());
    }
    Ok(format!("\"{s}\""))
}

fn projection(names: &[String]) -> Result<String> {
    if names.is_empty() {
        return Ok("*".into());
    }
    if names.len() > 1024 || names.iter().collect::<HashSet<_>>().len() != names.len() {
        return Err(invalid_selection());
    }
    Ok(names
        .iter()
        .map(|s| quoted(s))
        .collect::<Result<Vec<_>>>()?
        .join(", "))
}

const NATIVE: &str = "TABLE_TYPE = 'BASE TABLE' AND IS_TEMPORARY = 'NO' AND IS_ICEBERG = 'NO' AND IS_DYNAMIC = 'NO' AND IS_HYBRID = 'NO'";
const IDENTITY: &str = "CURRENT_USER(), CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_WAREHOUSE()";

impl Snowflake {
    fn new(config: Config, root: PathBuf, key: &[u8; 32]) -> Result<Self> {
        // The shared per-connection page key survives replica changes. Derive a
        // separate key for result handles so an adopted view cannot name other SQL.
        let master = hmac::Key::new(hmac::HMAC_SHA256, key);
        let tag = hmac::sign(&master, b"prokrust/snowflake/statement-snapshot/v1");
        Ok(Self {
            api: Api::new(config, root)?,
            snapshot_key: hmac::Key::new(hmac::HMAC_SHA256, tag.as_ref()),
        })
    }
    pub fn schemas() -> Result<SelectorSchemas> {
        SelectorSchemas::new([("v1", SELECTOR_SCHEMA)])
    }

    fn selection(&self, selector: &Selector) -> Result<Selection> {
        let parsed: Selection =
            serde_json::from_slice(&selector.canonical_json).map_err(|_| invalid_selection())?;
        match &parsed {
            Selection::Schema { schema } if self.api.config.schemas.contains(schema) => Ok(parsed),
            Selection::Table(t)
                if self.api.config.schemas.contains(&t.schema) && !invalid_identifier(&t.table) =>
            {
                Ok(parsed)
            }
            _ => Err(invalid_selection()),
        }
    }

    fn table(&self, selector: &Selector) -> Result<Table> {
        match self.selection(selector)? {
            Selection::Table(t) => Ok(t),
            _ => Err(invalid_selection()),
        }
    }

    fn select(&self, table: &Table, names: &[String]) -> Result<String> {
        if !self.api.config.schemas.contains(&table.schema) {
            return Err(invalid_selection());
        }
        Ok(format!(
            "SELECT {} FROM {}.{}.{}",
            projection(names)?,
            quoted(&self.api.config.database)?,
            quoted(&table.schema)?,
            quoted(&table.table)?
        ))
    }

    fn check_identity(&self, rows: &rows::Rows) -> Result<()> {
        let c = &self.api.config;
        let expected = [&c.expected_user, &c.role, &c.database, &c.warehouse];
        if rows.len() != 1 || !rows[0].iter().map(Option::as_ref).eq(expected.map(Some)) {
            return Err(Failure::denied(
                "Snowflake user, role, database or warehouse differs from the admitted binding",
            ));
        }
        Ok(())
    }

    async fn native_table(&self, t: &Table, context: &dyn Meter) -> Result<()> {
        if !self.api.config.schemas.contains(&t.schema) || invalid_identifier(&t.table) {
            return Err(invalid_selection());
        }
        // These literals use only the restricted identifier alphabet.
        let sql = format!(
            "SELECT {IDENTITY} FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}' AND {NATIVE} LIMIT 1",
            t.schema, t.table
        );
        let result = self.api.execute(sql, 10, context).await?;
        if result.data.is_empty() {
            return Err(Failure::new(
                ErrorCode::NotFound,
                "SOURCE_NOT_FOUND",
                "Snowflake native table is absent or inaccessible",
            ));
        }
        self.check_identity(&result.data)
    }

    async fn query(
        &self,
        t: &Table,
        fields: &[String],
        inspect: bool,
        context: &dyn Meter,
    ) -> Result<ResultSet> {
        let mut statement = self.select(t, fields)?;
        self.native_table(t, context).await?;
        if inspect {
            statement.push_str(" LIMIT 0");
        }
        let result = self
            .api
            .execute(statement, if inspect { 10 } else { 120 }, context)
            .await?;
        if !fields.is_empty()
            && !result
                .result_set_meta_data
                .row_type
                .iter()
                .map(|f| &f.name)
                .eq(fields)
        {
            return Err(changed());
        }
        Ok(result)
    }

    async fn list_tables(
        &self,
        schema: &str,
        after: &str,
        size: usize,
        context: &dyn Meter,
    ) -> Result<Vec<String>> {
        if !self.api.config.schemas.contains(&schema.to_owned())
            || (!after.is_empty() && invalid_identifier(after))
        {
            return Err(invalid_selection());
        }
        let sql = format!(
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '{schema}' AND {NATIVE} AND REGEXP_LIKE(TABLE_NAME, '^[A-Za-z_][A-Za-z0-9_$]{{0,254}}$') AND TABLE_NAME > '{after}' ORDER BY TABLE_NAME LIMIT {}",
            size + 1
        );
        let result = self.api.execute(sql, 10, context).await?;
        if result.result_set_meta_data.num_rows != result.data.len() as u64
            || result.data.len() > size + 1
        {
            return Err(malformed());
        }
        let mut tables = Vec::new();
        for row in result.data {
            let [Some(name)] = row.as_slice() else {
                return Err(malformed());
            };
            if invalid_identifier(name)
                || name.as_str() <= after
                || tables.last().is_some_and(|prev| prev >= name)
            {
                return Err(malformed());
            }
            tables.push(name.clone());
        }
        Ok(tables)
    }
}

#[async_trait]
impl SourceDiscovery for Snowflake {
    async fn probe(&self, context: &AttemptContext) -> Result<ProbeConnectionResponse> {
        context.source_rows(0)?;
        let result = self
            .api
            .execute(format!("SELECT {IDENTITY}"), 15, context)
            .await?;
        self.check_identity(&result.data)?;
        self.list_tables(&self.api.config.schemas[0], "", 1, context)
            .await?;
        Ok(ProbeConnectionResponse {
            usable: true,
            ..Default::default()
        })
    }

    async fn browse(
        &self,
        parent: Option<&Selector>,
        page_size: u32,
        cursor: Bytes,
        context: &AttemptContext,
    ) -> Result<BrowseSourcesResponse> {
        context.source_rows(0)?;
        let size = page_size.clamp(1, 100) as usize;
        let after = std::str::from_utf8(&cursor).map_err(|_| invalid_selection())?;
        if !after.is_empty() && invalid_identifier(after) {
            return Err(invalid_selection());
        }
        let (schema, names) = match parent.map(|p| self.selection(p)).transpose()? {
            None => {
                let mut names = self.api.config.schemas.clone();
                names.sort();
                names.retain(|name| name.as_str() > after);
                (None, names)
            }
            Some(Selection::Table(_)) => return Ok(BrowseSourcesResponse::default()),
            Some(Selection::Schema { schema }) => {
                let names = self.list_tables(&schema, after, size, context).await?;
                (Some(schema), names)
            }
        };
        let next_page_token = if names.len() > size {
            names[size - 1].as_bytes().to_vec()
        } else {
            vec![]
        };
        let entries = names
            .into_iter()
            .take(size)
            .map(|name| {
                let selector = match &schema {
                    Some(schema) => json!({"kind":"table","schema":schema,"table":name}),
                    None => json!({"kind":"schema","schema":name}),
                };
                Ok(SourceEntry {
                    display_name: name,
                    category: if schema.is_some() { "table" } else { "schema" }.into(),
                    selector: make_selector("v1", &selector)?.into(),
                    selectable: schema.is_some(),
                    ..Default::default()
                })
            })
            .collect::<Result<_>>()?;
        Ok(BrowseSourcesResponse {
            entries,
            next_page_token,
            ..Default::default()
        })
    }

    async fn inspect(
        &self,
        selector: &Selector,
        context: &AttemptContext,
    ) -> Result<InspectSourceResponse> {
        context.source_rows(0)?;
        let table = self.table(selector)?;
        let result = self.query(&table, &[], true, context).await?;
        let schema = rows::schema(&result.result_set_meta_data.row_type)?;
        Ok(InspectSourceResponse {
            schema: schema.into(),
            detected_formats: vec!["parquet".into()],
            ..Default::default()
        })
    }
}

fn invalid_config() -> Failure {
    Failure::invalid(
        "SOURCE_CONFIG_INVALID",
        "Snowflake configuration is invalid or outside its installation binding",
    )
}
fn invalid_selection() -> Failure {
    Failure::invalid(
        "SELECTOR_INVALID",
        "Expected an approved Snowflake schema, table and distinct column names",
    )
}
fn malformed() -> Failure {
    Failure::corrupted("Invalid or oversized Snowflake result")
}
fn changed() -> Failure {
    Failure::new(
        ErrorCode::FailedPrecondition,
        "SOURCE_CHANGED",
        "Pinned Snowflake result changed or expired, replan this scan",
    )
}

#[cfg(test)]
mod tests;
