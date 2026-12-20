//! Decode Snowflake's JSONv2 string values from the statement's own metadata.
//! Keep decimal and epoch values exact. Never infer a schema from a sample.
use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow::datatypes::{DataType as ArrowType, Field as ArrowField, Schema, TimeUnit};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use prokrust_connector_sdk::wire::{DataType, Field, RowSchema, TypeKind};
use prokrust_connector_sdk::{Failure, Result};
use serde::{Deserialize, Serialize};

use crate::{invalid_identifier, malformed};

pub(crate) type Rows = Vec<Vec<Option<String>>>;

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq)]
pub(crate) struct Column {
    pub name: String,
    #[serde(rename = "type")]
    kind: String,
    precision: Option<u8>,
    scale: Option<u8>,
    nullable: bool,
}

impl Column {
    fn arrow_type(&self) -> Result<ArrowType> {
        let unsupported = || {
            Failure::invalid(
                "SOURCE_TYPE_UNSUPPORTED",
                "Unsupported Snowflake column type, scale or precision",
            )
        };
        Ok(match self.kind.to_ascii_lowercase().as_str() {
            "text" => ArrowType::Utf8,
            "boolean" => ArrowType::Boolean,
            "real" => ArrowType::Float64,
            "fixed" => {
                let precision = self.precision.ok_or_else(unsupported)?;
                let scale = self.scale.ok_or_else(unsupported)?;
                if precision == 0 || precision > 38 || scale > precision {
                    return Err(unsupported());
                }
                if scale == 0 && precision <= 18 {
                    ArrowType::Int64
                } else {
                    ArrowType::Decimal128(precision, scale as i8)
                }
            }
            "date" => ArrowType::Date32,
            "timestamp_ntz" => ArrowType::Timestamp(TimeUnit::Microsecond, None),
            "timestamp_tz" | "timestamp_ltz" => {
                ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            _ => return Err(unsupported()),
        })
    }

    fn values(&self, index: usize, rows: &[Vec<Option<String>>]) -> Result<ArrayRef> {
        let strings = rows.iter().map(|row| row[index].as_deref());
        macro_rules! parse {
            ($parser:expr) => {
                strings
                    .map(|s| s.map($parser).transpose())
                    .collect::<Result<Vec<_>>>()?
            };
        }
        let array: ArrayRef = match self.arrow_type()? {
            ArrowType::Utf8 => Arc::new(StringArray::from_iter(strings)),
            ArrowType::Boolean => Arc::new(BooleanArray::from(parse!(|s: &str| s
                .parse::<bool>()
                .map_err(|_| malformed())))),
            ArrowType::Float64 => Arc::new(Float64Array::from(parse!(|s: &str| s
                .parse::<f64>()
                .map_err(|_| malformed())))),
            ArrowType::Date32 => Arc::new(Date32Array::from(parse!(|s: &str| s
                .parse::<i32>()
                .map_err(|_| malformed())))),
            ArrowType::Int64 => Arc::new(Int64Array::from(parse!(|s| i64::try_from(scaled(
                s,
                self.precision.ok_or_else(malformed)?,
                0
            )?)
            .map_err(|_| malformed())))),
            ArrowType::Decimal128(p, s) => Arc::new(
                Decimal128Array::from(parse!(|v| scaled(v, p, s as u8)))
                    .with_precision_and_scale(p, s)
                    .map_err(|_| malformed())?,
            ),
            ArrowType::Timestamp(TimeUnit::Microsecond, zone) => {
                let tz = self.kind.eq_ignore_ascii_case("timestamp_tz");
                let values = parse!(|value: &str| {
                    let seconds = if tz {
                        let (seconds, offset) = value.split_once(' ').ok_or_else(malformed)?;
                        if !offset
                            .parse::<i32>()
                            .is_ok_and(|m| (600..=2280).contains(&m))
                        {
                            return Err(malformed());
                        }
                        seconds
                    } else {
                        value
                    };
                    i64::try_from(scaled(seconds, 19, 6)?).map_err(|_| malformed())
                });
                Arc::new(TimestampMicrosecondArray::from(values).with_timezone_opt(zone))
            }
            _ => return Err(malformed()),
        };
        Ok(array)
    }
}

fn scaled(value: &str, precision: u8, scale: u8) -> Result<i128> {
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return Err(malformed());
    }
    let fraction = fraction.trim_end_matches('0');
    if fraction.len() > scale as usize {
        return Err(Failure::invalid(
            "SOURCE_PRECISION_LOSS",
            "Value cannot be represented exactly at the supported scale",
        ));
    }
    let digits = whole
        .bytes()
        .chain(fraction.bytes())
        .chain(std::iter::repeat_n(b'0', scale as usize - fraction.len()));
    let n = digits
        .into_iter()
        .try_fold(0i128, |n, d| {
            n.checked_mul(10)?.checked_add(i128::from(d - b'0'))
        })
        .ok_or_else(malformed)?;
    if n >= 10i128.pow(u32::from(precision)) {
        return Err(malformed());
    }
    Ok(if value.starts_with('-') { -n } else { n })
}

pub(crate) fn schema(columns: &[Column]) -> Result<RowSchema> {
    let mut names = HashSet::new();
    let mut fields = Vec::new();
    for col in columns {
        if invalid_identifier(&col.name) || !names.insert(&col.name) {
            return Err(malformed());
        }
        let mut data_type = DataType::default();
        data_type.kind = match col.arrow_type()? {
            ArrowType::Utf8 => TypeKind::Utf8,
            ArrowType::Boolean => TypeKind::Boolean,
            ArrowType::Int64 => TypeKind::Int64,
            ArrowType::Date32 => TypeKind::Date32,
            ArrowType::Float64 => TypeKind::Float64,
            ArrowType::Decimal128(p, s) => {
                data_type.decimal_precision = Some(p.into());
                data_type.decimal_scale = Some(s as u32);
                TypeKind::Decimal128
            }
            ArrowType::Timestamp(_, None) => TypeKind::LocalDatetimeMicros,
            ArrowType::Timestamp(_, Some(_)) => TypeKind::TimestampMicrosUtc,
            _ => return Err(malformed()),
        }
        .into();
        fields.push(Field {
            name: col.name.clone(),
            nullable: col.nullable,
            r#type: data_type.into(),
            ..Default::default()
        });
    }
    if fields.is_empty() {
        return Err(malformed());
    }
    Ok(RowSchema {
        fields,
        ..Default::default()
    })
}

pub(crate) fn batch(columns: &[Column], rows: &[Vec<Option<String>>]) -> Result<RecordBatch> {
    if rows.iter().any(|r| {
        r.len() != columns.len()
            || r.iter()
                .zip(columns)
                .any(|(v, c)| v.is_none() && !c.nullable)
    }) {
        return Err(malformed());
    }
    let mut arrays = Vec::with_capacity(columns.len());
    let mut fields = Vec::with_capacity(columns.len());
    for (i, col) in columns.iter().enumerate() {
        fields.push(ArrowField::new(&col.name, col.arrow_type()?, col.nullable));
        arrays.push(col.values(i, rows)?);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|_| malformed())
}
pub(crate) fn logical_pair(
    batch: &RecordBatch,
    source_id: &str,
    offset: u64,
) -> Result<(Bytes, Bytes)> {
    let end = offset
        .checked_add(batch.num_rows() as u64)
        .ok_or_else(malformed)?;
    let lineage_schema = Arc::new(Schema::new(vec![
        ArrowField::new("source_id", ArrowType::Utf8, false),
        ArrowField::new("source_row", ArrowType::UInt64, false),
    ]));
    let lineage = RecordBatch::try_new(
        lineage_schema,
        vec![
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                source_id,
                batch.num_rows(),
            ))),
            Arc::new(UInt64Array::from_iter_values(offset..end)),
        ],
    )
    .map_err(|_| malformed())?;
    Ok((parquet(batch)?, parquet(&lineage)?))
}

fn parquet(batch: &RecordBatch) -> Result<Bytes> {
    let options = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut writer =
        ArrowWriter::try_new(Vec::new(), batch.schema(), Some(options)).map_err(|_| malformed())?;
    writer.write(batch).map_err(|_| malformed())?;
    writer
        .into_inner()
        .map(Bytes::from)
        .map_err(|_| malformed())
}
