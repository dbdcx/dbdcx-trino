use std::collections::HashMap;
use std::sync::Arc;

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use dbdcx::Error;
use dbdcx::arrow_array::builder::{
    ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder, Float64Builder,
    Int16Builder, Int32Builder, Int64Builder, StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
    make_builder,
};
use dbdcx::arrow_array::{RecordBatch, RecordBatchOptions};
use dbdcx::arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use dbdcx::functions::Worker;
use serde::Deserialize;
use serde_json::value::RawValue;

#[derive(Deserialize)]
pub struct Column {
    name: String,
    #[serde(rename = "type")]
    kind: String,
}

impl Column {
    fn field(&self) -> Result<Field, Error> {
        let kind = self.kind.as_str();
        let base = kind.split(['(', ' ']).next().unwrap_or_default();
        let data_type = match base {
            "boolean" => DataType::Boolean,
            "varbinary" => DataType::Binary,
            "tinyint" | "smallint" => DataType::Int16,
            "integer" => DataType::Int32,
            "bigint" => DataType::Int64,
            "real" => DataType::Float32,
            "double" => DataType::Float64,
            "char" | "varchar" | "uuid" | "ipaddress" | "json" => DataType::Utf8,
            "date" => DataType::Date32,
            "time" | "timestamp" => {
                let zoned = kind.ends_with(" with time zone");
                let precision = kind.split_once('(').and_then(|(_, rest)| rest.split_once(')'));
                if precision.is_some_and(|(p, _)| !matches!(p.parse::<u8>(), Ok(0..=6))) {
                    return Err(Error::new("cast Trino temporal precision to at most 6"));
                }
                if base == "timestamp" {
                    DataType::Timestamp(TimeUnit::Microsecond, zoned.then(|| "Utc".into()))
                } else if !zoned {
                    DataType::Time64(TimeUnit::Microsecond)
                } else {
                    return Err(Error::new("cast Trino time with time zone to varchar"));
                }
            }
            "decimal" => {
                let (p, s) = kind
                    .strip_prefix("decimal(")
                    .and_then(|v| v.strip_suffix(')'))
                    .and_then(|v| v.split_once(','))
                    .ok_or("invalid Trino decimal type")?;
                let p: u8 = p.trim().parse().map_err(|_| Error::new("invalid Trino precision"))?;
                let s: u8 = s.trim().parse().map_err(|_| Error::new("invalid Trino scale"))?;
                if !(1..=38).contains(&p) || s > p {
                    return Err(Error::new("invalid Trino decimal precision or scale"));
                }
                DataType::Decimal128(p, s as i8)
            }
            _ => return Err(Error::new("unsupported Trino type, cast the column to varchar")),
        };
        let mut field = Field::new(&self.name, data_type, true);
        if kind == "json" {
            field = field.with_metadata(HashMap::from([("dbdcx:type".into(), "JSON".into())]));
        }
        Ok(field)
    }
}

pub fn schema(columns: &[Column]) -> Result<Schema, Error> {
    let fields = columns.iter().map(Column::field).collect::<Result<Vec<_>, _>>()?;
    Ok(Schema::new(fields))
}

fn decimal(s: &str, precision: u8, scale: i8) -> Option<i128> {
    let sign = if s.starts_with('-') { -1 } else { 1 };
    let s = s.strip_prefix('-').unwrap_or(s);
    let (whole, fraction) = s.split_once('.').unwrap_or((s, ""));
    let fraction = fraction.trim_end_matches('0');
    if whole.is_empty() || fraction.len() > scale as usize {
        return None;
    }
    let mut value = 0i128;
    for digit in whole.bytes().chain(fraction.bytes()) {
        if !digit.is_ascii_digit() {
            return None;
        }
        value = value.checked_mul(10)?.checked_add((digit - b'0') as i128)?;
    }
    let scaled = value.checked_mul(10i128.pow(scale as u32 - fraction.len() as u32))?;
    (scaled < 10i128.pow(precision.into())).then_some(sign * scaled)
}

fn timestamp(s: &str, zoned: bool) -> Option<i64> {
    if !zoned {
        return Some(
            NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
                .ok()?
                .and_utc()
                .timestamp_micros(),
        );
    }
    if let Some(time) = s.strip_suffix(" UTC") {
        return timestamp(time, false);
    }
    Some(
        DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f %:z")
            .ok()?
            .timestamp_micros(),
    )
}

fn append(builder: &mut dyn ArrayBuilder, field: &Field, value: Option<&str>) -> Option<()> {
    macro_rules! put {
        ($builder:ty, $parse:expr) => {{
            let array = builder.as_any_mut().downcast_mut::<$builder>()?;
            match value {
                None => array.append_null(),
                Some(s) => array.append_value(($parse)(s)?),
            }
        }};
    }
    match field.data_type() {
        DataType::Utf8 => builder
            .as_any_mut()
            .downcast_mut::<StringBuilder>()?
            .append_option(value),
        DataType::Binary => put!(BinaryBuilder, |s: &str| STANDARD.decode(s).ok()),
        DataType::Boolean => put!(BooleanBuilder, |s| match s {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        }),
        DataType::Int16 => put!(Int16Builder, |s: &str| s.parse().ok()),
        DataType::Int32 => put!(Int32Builder, |s: &str| s.parse().ok()),
        DataType::Int64 => put!(Int64Builder, |s: &str| s.parse().ok()),
        DataType::Float32 => put!(Float32Builder, |s: &str| s.parse().ok()),
        DataType::Float64 => put!(Float64Builder, |s: &str| s.parse().ok()),
        DataType::Decimal128(p, s) => put!(Decimal128Builder, |v| decimal(v, *p, *s)),
        DataType::Date32 => put!(Date32Builder, |s: &str| {
            let date = s.parse::<NaiveDate>().ok()?;
            i32::try_from(date.signed_duration_since(DateTime::UNIX_EPOCH.date_naive()).num_days()).ok()
        }),
        DataType::Time64(_) => put!(Time64MicrosecondBuilder, |s: &str| {
            let time = s.parse::<NaiveTime>().ok()?;
            Some(i64::from(time.num_seconds_from_midnight()) * 1_000_000 + i64::from(time.nanosecond() / 1000))
        }),
        DataType::Timestamp(_, zone) => put!(TimestampMicrosecondBuilder, |s| timestamp(s, zone.is_some())),
        _ => return None,
    }
    Some(())
}

pub struct Batch {
    schema: SchemaRef,
    columns: Vec<Box<dyn ArrayBuilder>>,
    rows: usize,
    bytes: usize,
}

impl Batch {
    pub fn new(schema: SchemaRef) -> Self {
        let columns = schema
            .fields()
            .iter()
            .map(|f| make_builder(f.data_type(), 64))
            .collect();
        Self {
            schema,
            columns,
            rows: 0,
            bytes: 0,
        }
    }

    pub fn check_schema(&self, actual: &Schema) -> Result<(), Error> {
        if actual.fields().len() != self.schema.fields().len() {
            return Err(Error::new("unexpected Trino column count"));
        }
        for (i, (field, expected)) in actual.fields().iter().zip(self.schema.fields()).enumerate() {
            // Hyper may replace aliases when it combines scans.
            if field.data_type() != expected.data_type()
                || field.metadata().get("dbdcx:type") != expected.metadata().get("dbdcx:type")
            {
                return Err(Error::new(format!(
                    "unexpected Trino type in column {}: expected {}, got {}",
                    i + 1,
                    expected.data_type(),
                    field.data_type()
                )));
            }
        }
        Ok(())
    }

    pub fn push(&mut self, row: &RawValue) -> Result<(), Error> {
        // Preserve the wire spelling of integers and decimals. A JSON float can lose precision.
        let values: Vec<&RawValue> = serde_json::from_str(row.get()).map_err(|_| Error::new("invalid Trino row"))?;
        if values.len() != self.columns.len() {
            return Err(Error::new("wrong Trino row width"));
        }
        self.bytes += 16 * values.len() + row.get().len();
        for (i, (column, value)) in self.columns.iter_mut().zip(values).enumerate() {
            let field = self.schema.field(i);
            let raw = value.get();
            let text;
            let value = if raw == "null" {
                None
            } else if raw.starts_with('"') {
                text = serde_json::from_str::<String>(raw).map_err(|_| Error::new("invalid Trino string"))?;
                Some(text.as_str())
            } else if matches!(field.data_type(), DataType::Utf8 | DataType::Binary) {
                return Err(Error::new("expected a Trino string"));
            } else {
                Some(raw)
            };
            append(column.as_mut(), field, value)
                .ok_or_else(|| Error::new(format!("invalid {} value in column {}", field.data_type(), i + 1)))?;
        }
        self.rows += 1;
        Ok(())
    }

    pub fn full(&self) -> bool {
        self.rows >= 4096 || self.bytes >= 1024 * 1024
    }

    pub async fn emit(&mut self, worker: &mut Worker) -> Result<(), Error> {
        if self.rows == 0 {
            return Ok(());
        }
        let arrays = self.columns.iter_mut().map(|c| c.finish()).collect();
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        let batch = RecordBatch::try_new_with_options(Arc::clone(&self.schema), arrays, &options)
            .map_err(|e| Error::new(e.to_string()))?;
        worker.yield_rows(&batch).await?;
        worker.progress(self.rows as u64);
        self.rows = 0;
        self.bytes = 0;
        Ok(())
    }
}
