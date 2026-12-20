//! Each plan pins one completed SELECT. No OFFSET or fresh SELECT during stage.
use async_trait::async_trait;
use bytes::Bytes;
use prokrust_connector_sdk::protocol::sha256_hex;
use prokrust_connector_sdk::wire::*;
use prokrust_connector_sdk::{
    AttemptContext, Failure, OutputWriter, PartitionWriter, PartitionedSource, PlanDefinition,
    Result, now,
};
use ring::hmac;
use serde::{Deserialize, Serialize};

use crate::api::{Meter, PartitionInfo, ResultSet, valid_handle};
use crate::rows::{self, Column, Rows};
use crate::{Snowflake, Table, changed, malformed};

const MAX_DESCRIPTOR: usize = 65536;
const ROWS_PER_FILE: usize = 8192;
const RETENTION: i64 = 20 * 3600;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Frozen {
    table: Table,
    projection: Vec<String>,
    handle: String,
    created_ms: i64,
    columns: Vec<Column>,
    parts: Vec<PartitionInfo>,
    first_digest: String,
    source_identity: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    frozen: Frozen,
    tag: String,
}

fn canonical(value: &impl Serialize) -> Result<Vec<u8>> {
    let bytes = serde_json_canonicalizer::to_vec(value).map_err(|_| malformed())?;
    if bytes.len() > MAX_DESCRIPTOR {
        return Err(Failure::invalid(
            "SOURCE_SNAPSHOT_LIMIT",
            "Snowflake result metadata exceeds the 64 KiB snapshot limit",
        ));
    }
    Ok(bytes)
}

fn first_digest(rows: &Rows) -> Result<String> {
    Ok(sha256_hex(
        &serde_json::to_vec(rows).map_err(|_| malformed())?,
    ))
}

impl Snowflake {
    fn locator(&self, t: &Table) -> String {
        format!(
            "snowflake://{}/{}/{}/{}",
            self.api.config.account_host, self.api.config.database, t.schema, t.table
        )
    }

    fn identity(&self, t: &Table) -> Result<String> {
        Ok(format!(
            "{}#source={}",
            self.locator(t),
            sha256_hex(&canonical(&self.api.config)?)
        ))
    }

    pub(crate) fn freeze(
        &self,
        t: Table,
        projection: Vec<String>,
        result: ResultSet,
    ) -> Result<SourceView> {
        let source_identity = self.identity(&t)?;
        let frozen = Frozen {
            table: t,
            projection,
            handle: result.statement_handle,
            created_ms: result.created_on,
            columns: result.result_set_meta_data.row_type,
            parts: result.result_set_meta_data.partition_info,
            first_digest: first_digest(&result.data)?,
            source_identity: source_identity.clone(),
        };
        let resolved = now();
        let mut expires = resolved.clone();
        expires.seconds = frozen.created_ms / 1000 + RETENTION;
        expires.nanos = 0;
        if expires.seconds <= resolved.seconds || frozen.created_ms / 1000 > resolved.seconds + 300
        {
            return Err(changed());
        }
        let tag = hex::encode(hmac::sign(&self.snapshot_key, &canonical(&frozen)?));
        let snapshot_descriptor = canonical(&Signed { frozen, tag })?;
        Ok(SourceView {
            consistency: Consistency::AtomicSourceSnapshot.into(),
            source_identity,
            snapshot_descriptor,
            resolved_at: resolved.into(),
            expires_at: expires.into(),
            ..Default::default()
        })
    }

    pub(crate) fn restore(&self, view: &SourceView) -> Result<Frozen> {
        if view.snapshot_descriptor.len() > MAX_DESCRIPTOR {
            return Err(changed());
        }
        let signed: Signed =
            serde_json::from_slice(&view.snapshot_descriptor).map_err(|_| changed())?;
        if canonical(&signed)? != view.snapshot_descriptor {
            return Err(changed());
        }
        let frozen = signed.frozen;
        hmac::verify(
            &self.snapshot_key,
            &canonical(&frozen)?,
            &hex::decode(signed.tag).map_err(|_| changed())?,
        )
        .map_err(|_| changed())?;
        let expires = view.expires_at.as_option().ok_or_else(changed)?;
        if !valid_handle(&frozen.handle)
            || frozen.parts.is_empty()
            || !self.api.config.schemas.contains(&frozen.table.schema)
            || frozen.source_identity != view.source_identity
            || self.identity(&frozen.table)? != view.source_identity
            || view.consistency.as_known() != Some(Consistency::AtomicSourceSnapshot)
            || expires.seconds != frozen.created_ms / 1000 + RETENTION
            || expires.nanos != 0
            || expires.seconds <= now().seconds
        {
            return Err(changed());
        }
        Ok(frozen)
    }

    pub(crate) async fn read_rows(
        &self,
        frozen: &Frozen,
        index: usize,
        context: &dyn Meter,
    ) -> Result<Rows> {
        let expected = frozen.parts.get(index).ok_or_else(changed)?;
        let rows = if index == 0 {
            let first = self.api.replay(&frozen.handle, context).await?;
            if first.created_on != frozen.created_ms
                || first.result_set_meta_data.partition_info != frozen.parts
                || first.result_set_meta_data.row_type != frozen.columns
                || first_digest(&first.data)? != frozen.first_digest
            {
                return Err(changed());
            }
            first.data
        } else {
            self.api.partition(&frozen.handle, index, context).await?
        };
        if rows.len() as u64 != expected.row_count
            || rows.iter().any(|row| row.len() != frozen.columns.len())
        {
            return Err(changed());
        }
        Ok(rows)
    }
}

fn descriptor(view: &SourceView, index: usize) -> Result<Vec<u8>> {
    canonical(&(sha256_hex(&view.snapshot_descriptor), index))
}

#[async_trait]
impl PartitionedSource for Snowflake {
    async fn plan(
        &self,
        input: &ExecutionInput,
        partitions: &mut PartitionWriter,
        context: &AttemptContext,
    ) -> Result<PlanDefinition> {
        context.source_rows(0)?;
        let options = &input.planning_options;
        if !options
            .accepted_consistency
            .contains(&Consistency::AtomicSourceSnapshot.into())
        {
            return Err(Failure::invalid(
                "SOURCE_VIEW_UNSUPPORTED",
                "Snowflake requires an atomic statement snapshot",
            ));
        }
        let table = self.table(&input.selector)?;
        let fields = &options.projected_source_fields;
        let source_view = match options.required_source_view.as_option() {
            Some(view) => view.clone(),
            None => {
                let result = self.query(&table, fields, false, context).await?;
                self.freeze(table.clone(), fields.clone(), result)?
            }
        };
        let frozen = self.restore(&source_view)?;
        if frozen.table != table || frozen.projection != *fields {
            return Err(changed());
        }
        let schema = rows::schema(&frozen.columns)?;
        for (idx, part) in frozen.parts.iter().enumerate() {
            partitions
                .append(
                    descriptor(&source_view, idx)?,
                    Some(part.uncompressed_size),
                    Some(part.row_count),
                )
                .await?;
        }
        Ok(PlanDefinition {
            source_view,
            output_kind: OutputKind::LogicalRows,
            schema: Some(schema),
            max_parallelism: frozen.parts.len().min(4) as u32,
            release_descriptor: Bytes::new(),
            projected_source_fields: frozen.projection,
        })
    }

    async fn stage(
        &self,
        plan: &ScanPlan,
        partition: &Partition,
        output: &mut OutputWriter,
        context: &AttemptContext,
    ) -> Result<()> {
        let view = &plan.source_view;
        let frozen = self.restore(view)?;
        let index = usize::try_from(partition.ordinal).map_err(|_| changed())?;
        if partition.read_descriptor != descriptor(view, index)?
            || plan.partition_count != frozen.parts.len() as u64
            || plan.projected_source_fields != frozen.projection
            || plan.schema.as_option() != Some(&rows::schema(&frozen.columns)?)
        {
            return Err(changed());
        }
        let part = frozen.parts.get(index).ok_or_else(changed)?;
        context.source_rows(0)?;
        if context
            .budget()
            .max_source_rows
            .is_some_and(|n| n < part.row_count)
        {
            return Err(Failure::new(
                connectrpc::ErrorCode::ResourceExhausted,
                "BUDGET_EXCEEDED",
                "Snowflake partition exceeds row budget",
            ));
        }
        let rows = self.read_rows(&frozen, index, context).await?;
        context.source_rows(rows.len() as u64)?;
        let version = sha256_hex(&view.snapshot_descriptor);
        let source = SourceObject {
            source_id: sha256_hex(&canonical(&(&view.source_identity, &version, index))?),
            original_locator: self.locator(&frozen.table),
            version,
            ..Default::default()
        };
        let mut offset = 0u64;
        for chunk in rows.chunks(ROWS_PER_FILE) {
            context.check()?;
            let batch = rows::batch(&frozen.columns, chunk)?;
            let (data, lineage) = rows::logical_pair(&batch, &source.source_id, offset)?;
            output
                .logical(
                    data,
                    lineage,
                    SourceInventory {
                        sources: vec![source.clone()],
                        ..Default::default()
                    },
                    chunk.len() as u64,
                )
                .await?;
            offset += chunk.len() as u64;
        }
        if offset != part.row_count {
            return Err(changed());
        }
        Ok(())
    }

    async fn release(&self, _input: &ExecutionInput, _plan: Option<&ScanPlan>) -> Result<()> {
        // Plans only contain completed statements. Snowflake expires their results.
        Ok(())
    }
}
