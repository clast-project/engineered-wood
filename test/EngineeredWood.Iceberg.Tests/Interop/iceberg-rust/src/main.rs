// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

//! One-off generator for the committed iceberg-rust corpus (`TestData/corpus/iceberg-rust`).
//!
//! `iceberg-rust-driver <warehouse-uri> <scenario> <out.json>` writes one table with iceberg-rust through a
//! memory catalog, then reopens it from its metadata file and records what iceberg-rust reads back: its metadata
//! (`describe`: snapshots, manifest lists, manifests, entries) and a scan of every snapshot (`scans`).
//! `generate_corpus.py` runs it once per scenario.
//!
//! Values, in a scenario's rows and in a scan, are JSON in their Iceberg physical form: integers in the
//! column's own unit (days, microseconds, nanoseconds), a decimal as its unscaled integer in a string, a float
//! as a number or "NaN", "Infinity", "-Infinity", a uuid as its canonical text, fixed and binary as base64,
//! a struct as an object.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::*;
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, TimeUnit};
use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{schema_to_arrow_schema, RecordBatchPartitionSplitter};
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, LocalFsStorage, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
use iceberg::spec::{
    DataFileFormat, FormatVersion, Literal, Manifest, ManifestList, NestedField, PrimitiveLiteral, PrimitiveType, Schema, StructType,
    Transform, Type, UnboundPartitionSpec,
};
use iceberg::table::{StaticTable, Table};
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

// ── Local file system for file:///C:/... locations ──
//
// iceberg-rust's LocalFsStorage maps file:///C:/x to the path /C:/x, which Windows cannot open. It leaves a
// path with no scheme alone, so this storage hands it C:/x. The locations iceberg-rust records stay
// file:///C:/...: an input or output file keeps the location it was asked for.

fn native(path: &str) -> String {
    match path.strip_prefix("file:///") {
        Some(rest) if rest.len() >= 2 && rest.as_bytes()[1] == b':' => rest.to_string(),
        _ => path.to_string(),
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct DriveLetterFs;

#[async_trait]
#[typetag::serde]
impl Storage for DriveLetterFs {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        LocalFsStorage::new().exists(&native(path)).await
    }
    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        LocalFsStorage::new().metadata(&native(path)).await
    }
    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        LocalFsStorage::new().read(&native(path)).await
    }
    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        LocalFsStorage::new().reader(&native(path)).await
    }
    async fn write(&self, path: &str, bs: Bytes) -> iceberg::Result<()> {
        LocalFsStorage::new().write(&native(path), bs).await
    }
    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        LocalFsStorage::new().writer(&native(path)).await
    }
    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        LocalFsStorage::new().delete(&native(path)).await
    }
    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        LocalFsStorage::new().delete_prefix(&native(path)).await
    }
    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        LocalFsStorage::new().delete_stream(paths.map(|p| native(&p)).boxed()).await
    }
    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }
    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct DriveLetterFsFactory;

#[typetag::serde]
impl StorageFactory for DriveLetterFsFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(Arc::new(DriveLetterFs))
    }
}

fn file_io() -> FileIO {
    FileIOBuilder::new(Arc::new(DriveLetterFsFactory)).build()
}

// ── Rows: JSON in physical form to Arrow ──

fn float(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) if s == "NaN" => Some(f64::NAN),
        Value::String(s) if s == "Infinity" => Some(f64::INFINITY),
        Value::String(s) if s == "-Infinity" => Some(f64::NEG_INFINITY),
        _ => v.as_f64(),
    }
}

fn bytes_of(v: &Value, uuid: bool) -> Option<Vec<u8>> {
    let s = v.as_str()?;
    Some(if uuid { uuid::Uuid::parse_str(s).unwrap().as_bytes().to_vec() } else { B64.decode(s).unwrap() })
}

fn build_array(field: &Field, ty: &Type, values: &[&Value]) -> Res<ArrayRef> {
    let ints = || values.iter().map(|v| v.as_i64()).collect::<Vec<_>>();
    Ok(match field.data_type() {
        DataType::Boolean => Arc::new(BooleanArray::from(values.iter().map(|v| v.as_bool()).collect::<Vec<_>>())),
        DataType::Int32 => Arc::new(Int32Array::from(ints().into_iter().map(|v| v.map(|x| x as i32)).collect::<Vec<_>>())),
        DataType::Int64 => Arc::new(Int64Array::from(ints())),
        DataType::Date32 => Arc::new(Date32Array::from(ints().into_iter().map(|v| v.map(|x| x as i32)).collect::<Vec<_>>())),
        DataType::Time64(TimeUnit::Microsecond) => Arc::new(Time64MicrosecondArray::from(ints())),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            Arc::new(TimestampMicrosecondArray::from(ints()).with_timezone_opt(tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            Arc::new(TimestampNanosecondArray::from(ints()).with_timezone_opt(tz.clone()))
        }
        DataType::Float32 => Arc::new(Float32Array::from(values.iter().map(|v| float(v).map(|x| x as f32)).collect::<Vec<_>>())),
        DataType::Float64 => Arc::new(Float64Array::from(values.iter().map(|v| float(v)).collect::<Vec<_>>())),
        DataType::Decimal128(p, s) => Arc::new(
            Decimal128Array::from(values.iter().map(|v| v.as_str().map(|t| t.parse::<i128>().unwrap())).collect::<Vec<_>>())
                .with_precision_and_scale(*p, *s)?,
        ),
        DataType::Utf8 => Arc::new(StringArray::from(values.iter().map(|v| v.as_str()).collect::<Vec<_>>())),
        DataType::LargeUtf8 => Arc::new(LargeStringArray::from(values.iter().map(|v| v.as_str()).collect::<Vec<_>>())),
        DataType::Binary | DataType::LargeBinary => {
            let owned: Vec<Option<Vec<u8>>> = values.iter().map(|v| bytes_of(v, false)).collect();
            let refs: Vec<Option<&[u8]>> = owned.iter().map(|b| b.as_deref()).collect();
            if matches!(field.data_type(), DataType::Binary) {
                Arc::new(BinaryArray::from_opt_vec(refs))
            } else {
                Arc::new(LargeBinaryArray::from_opt_vec(refs))
            }
        }
        DataType::FixedSizeBinary(n) => {
            let uuid = matches!(ty, Type::Primitive(PrimitiveType::Uuid));
            let owned: Vec<Option<Vec<u8>>> = values.iter().map(|v| bytes_of(v, uuid)).collect();
            if owned.iter().all(|b| b.is_none()) {
                arrow_array::new_null_array(field.data_type(), values.len())
            } else {
                Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(owned.into_iter(), *n)?)
            }
        }
        DataType::Struct(fields) => {
            let Type::Struct(st) = ty else { return Err(format!("{} is not a struct", field.name()).into()) };
            let null = Value::Null;
            let mut children = Vec::new();
            for (child, child_ty) in fields.iter().zip(st.fields()) {
                let column: Vec<&Value> = values.iter().map(|v| v.get(child.name()).unwrap_or(&null)).collect();
                children.push(build_array(child, &child_ty.field_type, &column)?);
            }
            let nulls = NullBuffer::from(values.iter().map(|v| !v.is_null()).collect::<Vec<_>>());
            Arc::new(StructArray::try_new(fields.clone(), children, Some(nulls))?)
        }
        other => return Err(format!("no row builder for {other}").into()),
    })
}

fn batch(schema: &Schema, rows: &Value) -> Res<RecordBatch> {
    let arrow = Arc::new(schema_to_arrow_schema(schema)?);
    let rows = rows.as_array().unwrap();
    for row in rows {
        for key in row.as_object().unwrap().keys() {
            if schema.field_by_name(key).is_none() {
                return Err(format!("row names {key}, which the schema does not have").into());
            }
        }
    }
    let null = Value::Null;
    let mut columns = Vec::new();
    for (field, nested) in arrow.fields().iter().zip(schema.as_struct().fields()) {
        let values: Vec<&Value> = rows.iter().map(|r| r.get(field.name()).unwrap_or(&null)).collect();
        columns.push(build_array(field, &nested.field_type, &values)?);
    }
    Ok(RecordBatch::try_new(arrow, columns)?)
}

// ── Arrow to JSON, for the scans ──

fn encode_float(x: f64) -> Value {
    if x.is_nan() {
        json!("NaN")
    } else if x.is_infinite() {
        json!(if x > 0.0 { "Infinity" } else { "-Infinity" })
    } else {
        json!(x)
    }
}

fn encode(array: &dyn Array, row: usize, ty: Option<&Type>) -> Res<Value> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    Ok(match array.data_type() {
        DataType::Boolean => json!(array.as_boolean().value(row)),
        DataType::Int32 => json!(array.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => json!(array.as_primitive::<Int64Type>().value(row)),
        DataType::Date32 => json!(array.as_primitive::<Date32Type>().value(row)),
        DataType::Time64(TimeUnit::Microsecond) => json!(array.as_primitive::<Time64MicrosecondType>().value(row)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => json!(array.as_primitive::<TimestampMicrosecondType>().value(row)),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => json!(array.as_primitive::<TimestampNanosecondType>().value(row)),
        DataType::Float32 => encode_float(array.as_primitive::<Float32Type>().value(row) as f64),
        DataType::Float64 => encode_float(array.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(_, _) => json!(array.as_primitive::<Decimal128Type>().value(row).to_string()),
        DataType::Utf8 => json!(array.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => json!(array.as_string::<i64>().value(row)),
        DataType::Utf8View => json!(array.as_string_view().value(row)),
        DataType::Binary => json!(B64.encode(array.as_binary::<i32>().value(row))),
        DataType::LargeBinary => json!(B64.encode(array.as_binary::<i64>().value(row))),
        DataType::BinaryView => json!(B64.encode(array.as_binary_view().value(row))),
        DataType::FixedSizeBinary(_) => {
            let bytes = array.as_fixed_size_binary().value(row);
            if matches!(ty, Some(Type::Primitive(PrimitiveType::Uuid))) {
                json!(uuid::Uuid::from_slice(bytes)?.to_string())
            } else {
                json!(B64.encode(bytes))
            }
        }
        // The scan returns a constant column, such as _last_updated_sequence_number, run-end encoded.
        DataType::RunEndEncoded(ends, _) if ends.data_type() == &DataType::Int32 => {
            let run = array.as_run::<Int32Type>();
            return encode(run.values().as_ref(), run.get_physical_index(row), ty);
        }
        DataType::Dictionary(_, value) => {
            let plain = arrow_cast::cast(&array.slice(row, 1), value)?;
            return encode(plain.as_ref(), 0, ty);
        }
        DataType::Struct(fields) => {
            let st = array.as_struct();
            let mut object = Map::new();
            for (i, child) in fields.iter().enumerate() {
                let child_ty = match ty {
                    Some(Type::Struct(t)) => t.field_by_name(child.name()).map(|f| f.field_type.as_ref()),
                    _ => None,
                };
                object.insert(child.name().clone(), encode(st.column(i).as_ref(), row, child_ty)?);
            }
            Value::Object(object)
        }
        other => return Err(format!("no capture form for {other}").into()),
    })
}

// ── Metadata facts ──

fn literal(l: &Option<Literal>) -> Value {
    match l {
        None => Value::Null,
        Some(Literal::Primitive(p)) => match p {
            PrimitiveLiteral::Boolean(b) => json!(b),
            PrimitiveLiteral::Int(i) => json!(i),
            PrimitiveLiteral::Long(i) => json!(i),
            PrimitiveLiteral::Float(f) => encode_float(f.0 as f64),
            PrimitiveLiteral::Double(f) => encode_float(f.0),
            PrimitiveLiteral::String(s) => json!(s),
            PrimitiveLiteral::Binary(b) => json!(B64.encode(b)),
            PrimitiveLiteral::Int128(i) => json!(i.to_string()),
            PrimitiveLiteral::UInt128(i) => json!(i.to_string()),
            other => json!(format!("{other:?}")),
        },
        Some(other) => json!(format!("{other:?}")),
    }
}

async fn describe(table: &Table) -> Res<Value> {
    let md = table.metadata();
    let io = table.file_io();
    let mut snapshots = Vec::new();
    for snapshot in md.snapshots() {
        // Raw, as written: entries' inherited fields (sequence numbers, first_row_id) are not filled in.
        let list = ManifestList::parse_with_version(&io.new_input(snapshot.manifest_list())?.read().await?, md.format_version())?;
        let mut manifests = Vec::new();
        for mf in list.entries() {
            let manifest = Manifest::parse_avro(&io.new_input(&mf.manifest_path)?.read().await?)?;
            let mut entries = Vec::new();
            for entry in manifest.entries() {
                let file = entry.data_file();
                let bounds = |m: &std::collections::HashMap<i32, iceberg::spec::Datum>| -> BTreeMap<String, String> {
                    m.iter().map(|(k, d)| (k.to_string(), B64.encode(d.to_bytes().unwrap()))).collect()
                };
                let counts = |m: &std::collections::HashMap<i32, u64>| -> BTreeMap<String, u64> {
                    m.iter().map(|(k, v)| (k.to_string(), *v)).collect()
                };
                entries.push(json!({
                    "status": format!("{:?}", entry.status()),
                    "snapshot_id": entry.snapshot_id(),
                    "sequence_number": entry.sequence_number(),
                    "file_sequence_number": entry.file_sequence_number,
                    "content": format!("{:?}", file.content_type()),
                    "file_path": file.file_path(),
                    "file_format": format!("{:?}", file.file_format()),
                    "partition": file.partition().iter().map(|l| literal(&l.cloned())).collect::<Vec<_>>(),
                    "record_count": file.record_count(),
                    "file_size_in_bytes": file.file_size_in_bytes(),
                    "first_row_id": file.first_row_id(),
                    "column_sizes": counts(file.column_sizes()),
                    "value_counts": counts(file.value_counts()),
                    "null_value_counts": counts(file.null_value_counts()),
                    "nan_value_counts": counts(file.nan_value_counts()),
                    "lower_bounds": bounds(file.lower_bounds()),
                    "upper_bounds": bounds(file.upper_bounds()),
                }));
            }
            manifests.push(json!({
                "manifest_path": mf.manifest_path,
                "content": format!("{:?}", mf.content),
                "partition_spec_id": mf.partition_spec_id,
                "sequence_number": mf.sequence_number,
                "min_sequence_number": mf.min_sequence_number,
                "added_snapshot_id": mf.added_snapshot_id,
                "added_files_count": mf.added_files_count,
                "existing_files_count": mf.existing_files_count,
                "deleted_files_count": mf.deleted_files_count,
                "added_rows_count": mf.added_rows_count,
                "existing_rows_count": mf.existing_rows_count,
                "deleted_rows_count": mf.deleted_rows_count,
                "first_row_id": mf.first_row_id,
                "format_version": format!("{:?}", manifest.metadata().format_version()),
                "entries": entries,
            }));
        }
        snapshots.push(json!({
            "snapshot_id": snapshot.snapshot_id(),
            "parent_snapshot_id": snapshot.parent_snapshot_id(),
            "sequence_number": snapshot.sequence_number(),
            "schema_id": snapshot.schema_id(),
            "operation": format!("{:?}", snapshot.summary().operation),
            "summary": snapshot.summary().additional_properties.iter().collect::<BTreeMap<_, _>>(),
            "manifest_list": snapshot.manifest_list(),
            "first_row_id": snapshot.first_row_id(),
            "added_rows": snapshot.added_rows_count(),
            "manifests": manifests,
        }));
    }
    Ok(json!({
        "format_version": format!("{:?}", md.format_version()),
        "location": md.location(),
        "current_snapshot_id": md.current_snapshot_id(),
        "current_schema_id": md.current_schema_id(),
        "default_spec_id": md.default_partition_spec_id(),
        "last_sequence_number": md.last_sequence_number(),
        "last_column_id": md.last_column_id(),
        "next_row_id": md.next_row_id(),
        "schema_ids": md.schemas_iter().map(|s| s.schema_id()).collect::<Vec<_>>(),
        "snapshot_log": md.history().iter().map(|l| l.snapshot_id).collect::<Vec<_>>(),
        "snapshots": snapshots,
    }))
}

/// iceberg-rust's scan of one snapshot, with the lineage columns on a v3 table; an error is recorded as such.
async fn scan(table: &Table, snapshot_id: i64) -> Value {
    match scan_rows(table, snapshot_id).await {
        Ok(v) => v,
        Err(e) => json!({ "error": e.to_string() }),
    }
}

async fn scan_rows(table: &Table, snapshot_id: i64) -> Res<Value> {
    let md = table.metadata();
    let snapshot = md.snapshot_by_id(snapshot_id).ok_or("no such snapshot")?;
    let schema = snapshot.schema(md)?;
    let mut columns: Vec<String> = schema.as_struct().fields().iter().map(|f| f.name.clone()).collect();
    if md.format_version() >= FormatVersion::V3 {
        columns.push("_row_id".into());
        columns.push("_last_updated_sequence_number".into());
    }
    let batches: Vec<RecordBatch> =
        table.scan().snapshot_id(snapshot_id).select(columns.clone()).build()?.to_arrow().await?.try_collect().await?;
    let mut rows = Vec::new();
    for b in &batches {
        let names: Vec<String> = b.schema().fields().iter().map(|f| f.name().clone()).collect();
        if names != columns {
            return Err(format!("scan returned columns {names:?}, asked for {columns:?}").into());
        }
        for r in 0..b.num_rows() {
            let mut row = Vec::new();
            for (i, name) in columns.iter().enumerate() {
                let ty = schema.field_by_name(name).map(|f| f.field_type.as_ref());
                row.push(encode(b.column(i).as_ref(), r, ty)?);
            }
            rows.push(Value::Array(row));
        }
    }
    Ok(json!({ "columns": columns, "rows": rows }))
}

// ── Writing ──

struct Ctx {
    catalog: iceberg::memory::MemoryCatalog,
    ns: NamespaceIdent,
}

impl Ctx {
    async fn create(&self, name: &str, schema: Schema, spec: UnboundPartitionSpec, v: FormatVersion) -> Res<Table> {
        let creation = TableCreation::builder()
            .name(name.to_string())
            .schema(schema)
            .partition_spec(spec)
            .format_version(v)
            .build();
        Ok(self.catalog.create_table(&self.ns, creation).await?)
    }

    /// Writes `rows` with the table's current schema and spec, one file per partition, and fast-appends them.
    async fn append(&self, table: &Table, prefix: &str, rows: Value) -> Res<Table> {
        let md = table.metadata();
        let schema = md.current_schema().clone();
        let spec = md.default_partition_spec().clone();
        let builder = DataFileWriterBuilder::new(RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(WriterProperties::builder().build(), schema.clone()),
            table.file_io().clone(),
            DefaultLocationGenerator::new(md)?,
            DefaultFileNameGenerator::new(prefix.to_string(), None, DataFileFormat::Parquet),
        ));
        let data = batch(&schema, &rows)?;
        let mut files = Vec::new();
        if spec.is_unpartitioned() {
            let mut writer = builder.build(None).await?;
            writer.write(data).await?;
            files.extend(writer.close().await?);
        } else {
            let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(schema.clone(), spec.clone())?;
            for (key, part) in splitter.split(&data)? {
                let mut writer = builder.build(Some(key)).await?;
                writer.write(part).await?;
                files.extend(writer.close().await?);
            }
        }
        let tx = Transaction::new(table);
        let tx = tx.fast_append().add_data_files(files).apply(tx)?;
        Ok(tx.commit(&self.catalog).await?)
    }

    async fn commit(&self, table: &Table, f: impl FnOnce(Transaction) -> iceberg::Result<Transaction>) -> Res<Table> {
        Ok(f(Transaction::new(table))?.commit(&self.catalog).await?)
    }
}

fn prim(p: PrimitiveType) -> Type {
    Type::Primitive(p)
}

fn schema(fields: Vec<NestedField>) -> Res<Schema> {
    Ok(Schema::builder().with_fields(fields.into_iter().map(Arc::new)).build()?)
}

fn spec(fields: &[(i32, &str, Transform)]) -> Res<UnboundPartitionSpec> {
    let mut b = UnboundPartitionSpec::builder();
    for (source, name, transform) in fields {
        b = b.add_partition_field(*source, *name, *transform)?;
    }
    Ok(b.build())
}

async fn scenario(ctx: &Ctx, name: &str) -> Res<Table> {
    use PrimitiveType::*;
    match name {
        // v2, identity + bucket + truncate partitions, three appends, then the first snapshot expired.
        "v2_part" => {
            let s = schema(vec![
                NestedField::required(1, "id", prim(Long)),
                NestedField::optional(2, "s", prim(String)),
                NestedField::optional(3, "n", prim(Int)),
                NestedField::optional(4, "t", prim(String)),
            ])?;
            let p = spec(&[(2, "s", Transform::Identity), (3, "n_b", Transform::Bucket(16)), (4, "t_t", Transform::Truncate(4))])?;
            let t = ctx.create(name, s, p, FormatVersion::V2).await?;
            let t = ctx.append(&t, "a1", json!([
                {"id": 1, "s": "a", "n": 1, "t": "alpha"},
                {"id": 2, "s": "a", "n": 2, "t": "alphabet"},
                {"id": 3, "s": "b", "n": 3, "t": "beta"},
                {"id": 4, "s": "b", "n": 17, "t": "be"},
                {"id": 5, "s": "c", "n": -5, "t": "gamma"},
            ])).await?;
            let first = t.metadata().current_snapshot_id().unwrap();
            let t = ctx.append(&t, "a2", json!([
                {"id": 6, "s": "a", "n": 1, "t": "alpine"},
                {"id": 7, "s": "d", "n": 100, "t": "delta"},
                {"id": 8, "s": "é", "n": 8, "t": "épée-x"},
            ])).await?;
            let t = ctx.append(&t, "a3", json!([
                {"id": 9},
                {"id": 10, "s": "b", "n": 3, "t": "b"},
            ])).await?;
            ctx.commit(&t, |tx| tx.expire_snapshots().expire_snapshot_ids([first]).apply(tx)).await
        }
        // v2, year/month/day/hour partitions over date, timestamp and timestamptz, values on both sides of 1970.
        "v2_time" => {
            let s = schema(vec![
                NestedField::required(1, "id", prim(Long)),
                NestedField::optional(2, "dt", prim(Date)),
                NestedField::optional(3, "ts", prim(Timestamp)),
                NestedField::optional(4, "tz", prim(Timestamptz)),
                NestedField::optional(5, "th", prim(Timestamp)),
            ])?;
            // Two time transforms of one column are refused as redundant (as Java refuses them), so hour has its own.
            let p = spec(&[
                (2, "dt_y", Transform::Year),
                (3, "ts_m", Transform::Month),
                (4, "tz_d", Transform::Day),
                (5, "th_h", Transform::Hour),
            ])?;
            let t = ctx.create(name, s, p, FormatVersion::V2).await?;
            let t = ctx.append(&t, "a1", json!([
                {"id": 1, "dt": 19676, "ts": 1700043000000000i64, "tz": 1700043000000000i64, "th": 1700043000000000i64},
                {"id": 2, "dt": 19677, "ts": 1700046600000001i64, "tz": 1700129400000000i64, "th": 1700046600000001i64},
                {"id": 3, "dt": 11016, "ts": 951782400000000i64, "tz": 951868799999999i64, "th": 951868799999999i64},
            ])).await?;
            ctx.append(&t, "a2", json!([
                {"id": 4, "dt": -1, "ts": -1, "tz": -1, "th": -1},
                {"id": 5, "dt": 0, "ts": 0, "tz": 0, "th": 0},
                {"id": 6, "dt": -365, "ts": -3600000001i64, "tz": -86400000000i64, "th": -3600000001i64},
                {"id": 7},
            ])).await
        }
        // v2, unpartitioned, every primitive type iceberg-rust writes, with extremes, NaN and nulls.
        "v2_types" => {
            let s = schema(vec![
                NestedField::required(1, "id", prim(Long)),
                NestedField::optional(2, "b", prim(Boolean)),
                NestedField::optional(3, "i", prim(Int)),
                NestedField::optional(4, "l", prim(Long)),
                NestedField::optional(5, "f", prim(Float)),
                NestedField::optional(6, "d", prim(Double)),
                NestedField::optional(7, "dec", prim(Decimal { precision: 9, scale: 2 })),
                NestedField::optional(8, "dw", prim(Decimal { precision: 38, scale: 6 })),
                NestedField::optional(9, "dt", prim(Date)),
                NestedField::optional(10, "tm", prim(Time)),
                NestedField::optional(11, "ts", prim(Timestamp)),
                NestedField::optional(12, "tz", prim(Timestamptz)),
                NestedField::optional(13, "s", prim(String)),
                NestedField::optional(14, "u", prim(Uuid)),
                NestedField::optional(15, "fx", prim(Fixed(4))),
                NestedField::optional(16, "bn", prim(Binary)),
            ])?;
            let t = ctx.create(name, s, UnboundPartitionSpec::builder().build(), FormatVersion::V2).await?;
            let t = ctx.append(&t, "a1", json!([
                {"id": 1, "b": true, "i": i32::MIN, "l": i64::MIN, "f": 1.5, "d": -0.0, "dec": "-12345",
                 "dw": "123456789012345678901234567890", "dt": -719162, "tm": 0, "ts": -62135596800000000i64, "tz": 0,
                 "s": "", "u": "00000000-0000-0000-0000-000000000000", "fx": "AAAAAA==", "bn": ""},
                {"id": 2, "b": false, "i": i32::MAX, "l": i64::MAX, "f": "NaN", "d": "Infinity", "dec": "99999999",
                 "dw": "-99999999999999999999999999999999999999", "dt": 2932896, "tm": 86399999999i64,
                 "ts": 253402300799999999i64, "tz": 1700043000123456i64, "s": "héllo wörld ✓",
                 "u": "f79c3e09-677c-4bbd-a479-3f349cb785e7", "fx": "/////w==", "bn": "AAEC/w=="},
                {"id": 3},
            ])).await?;
            ctx.append(&t, "a2", json!([
                {"id": 4, "b": true, "i": 0, "l": 0, "f": "-Infinity", "d": "NaN", "dec": "0", "dw": "1",
                 "dt": 0, "tm": 43200000000i64, "ts": 0, "tz": -1, "s": "zzz", "u": "123e4567-e89b-12d3-a456-426614174000",
                 "fx": "AQIDBA==", "bn": "gA=="},
                {"id": 5, "f": 0.1, "d": 3.141592653589793, "dec": "-1", "s": "\u{0}nul"},
            ])).await
        }
        // v2, add a top-level and a nested column, then drop one.
        "v2_evolve" => {
            let s = schema(vec![
                NestedField::required(1, "id", prim(Long)),
                NestedField::optional(2, "a", prim(String)),
                NestedField::optional(3, "st", Type::Struct(StructType::new(vec![
                    Arc::new(NestedField::optional(4, "x", prim(Int))),
                ]))),
            ])?;
            let t = ctx.create(name, s, UnboundPartitionSpec::builder().build(), FormatVersion::V2).await?;
            let t = ctx.append(&t, "a1", json!([
                {"id": 1, "a": "one", "st": {"x": 1}},
                {"id": 2, "a": "two"},
            ])).await?;
            let t = ctx.commit(&t, |tx| {
                tx.update_schema()
                    .add_column(AddColumn::optional("b", prim(Int)))
                    .add_column(AddColumn::builder().parent("st").name("y").field_type(prim(String)).build())
                    .apply(tx)
            }).await?;
            let t = ctx.append(&t, "a2", json!([
                {"id": 3, "a": "three", "b": 30, "st": {"x": 3, "y": "y3"}},
                {"id": 4, "st": {"y": "y4"}},
            ])).await?;
            let t = ctx.commit(&t, |tx| tx.update_schema().delete_column("a").apply(tx)).await?;
            ctx.append(&t, "a3", json!([{"id": 5, "b": 50, "st": {"x": 5}}])).await
        }
        // v1 with v1 manifests, upgraded to v2, appended to again.
        "v1_v2" => {
            let s = schema(vec![
                NestedField::required(1, "id", prim(Long)),
                NestedField::optional(2, "p", prim(Int)),
                NestedField::optional(3, "s", prim(String)),
            ])?;
            let t = ctx.create(name, s, spec(&[(2, "p", Transform::Identity)])?, FormatVersion::V1).await?;
            let t = ctx.append(&t, "a1", json!([{"id": 1, "p": 1, "s": "a"}, {"id": 2, "p": 2, "s": "b"}])).await?;
            let t = ctx.append(&t, "a2", json!([{"id": 3, "p": 1, "s": "c"}])).await?;
            let t = ctx.commit(&t, |tx| tx.upgrade_table_version().set_format_version(FormatVersion::V2).apply(tx)).await?;
            ctx.append(&t, "a3", json!([{"id": 4, "p": 3, "s": "d"}, {"id": 5, "s": "e"}])).await
        }
        // v3, nanosecond timestamps, day(timestamptz_ns) partitions: lineage across three appends of several files.
        "v3_lineage" => {
            let s = schema(vec![
                NestedField::required(1, "id", prim(Long)),
                NestedField::optional(2, "ns", prim(TimestampNs)),
                NestedField::optional(3, "tzns", prim(TimestamptzNs)),
                NestedField::optional(4, "s", prim(String)),
            ])?;
            let t = ctx.create(name, s, spec(&[(3, "tz_d", Transform::Day)])?, FormatVersion::V3).await?;
            let t = ctx.append(&t, "a1", json!([
                {"id": 1, "ns": 1700043000123456789i64, "tzns": 1700043000123456789i64, "s": "a"},
                {"id": 2, "ns": 1700129400000000001i64, "tzns": 1700129400000000001i64, "s": "b"},
                {"id": 3, "ns": 1700043000000000000i64, "tzns": 1700043000999999999i64, "s": "c"},
            ])).await?;
            let t = ctx.append(&t, "a2", json!([
                {"id": 4, "ns": -1, "tzns": -1, "s": "d"},
                {"id": 5, "ns": 0, "tzns": 0, "s": "e"},
            ])).await?;
            ctx.append(&t, "a3", json!([
                {"id": 6, "ns": 1700043000000000000i64, "tzns": 1700043000000000000i64, "s": "f"},
                {"id": 7, "s": "g"},
            ])).await
        }
        // v3, defaults: a required column and an optional one with initial defaults, and a nested field with one.
        "v3_defaults" => {
            let s = schema(vec![
                NestedField::required(1, "id", prim(Long)),
                NestedField::optional(2, "st", Type::Struct(StructType::new(vec![
                    Arc::new(NestedField::optional(3, "x", prim(Int))),
                ]))),
            ])?;
            let t = ctx.create(name, s, UnboundPartitionSpec::builder().build(), FormatVersion::V3).await?;
            let t = ctx.append(&t, "a1", json!([{"id": 1, "st": {"x": 1}}, {"id": 2}])).await?;
            let t = ctx.commit(&t, |tx| {
                tx.update_schema()
                    .add_column(AddColumn::required("r", prim(Int), Literal::int(7)))
                    .add_column(
                        AddColumn::builder()
                            .name("o")
                            .field_type(prim(String))
                            .initial_default(Literal::string("dflt"))
                            .write_default(Literal::string("dflt"))
                            .build(),
                    )
                    .add_column(
                        AddColumn::builder().parent("st").name("y").field_type(prim(Int)).initial_default(Literal::int(5)).build(),
                    )
                    .apply(tx)
            }).await?;
            ctx.append(&t, "a2", json!([
                {"id": 3, "r": 30, "o": "x", "st": {"x": 3, "y": 33}},
                {"id": 4, "r": 7, "st": {"y": 5}},
            ])).await
        }
        // v2 with two appends, upgraded to v3, two more: lineage starts mid-table.
        "v2_v3" => {
            let s = schema(vec![
                NestedField::required(1, "id", prim(Long)),
                NestedField::optional(2, "s", prim(String)),
            ])?;
            let t = ctx.create(name, s, UnboundPartitionSpec::builder().build(), FormatVersion::V2).await?;
            let t = ctx.append(&t, "a1", json!([{"id": 1, "s": "a"}, {"id": 2, "s": "b"}])).await?;
            let t = ctx.append(&t, "a2", json!([{"id": 3, "s": "c"}])).await?;
            let t = ctx.commit(&t, |tx| tx.upgrade_table_version().set_format_version(FormatVersion::V3).apply(tx)).await?;
            let t = ctx.append(&t, "a3", json!([{"id": 4, "s": "d"}, {"id": 5, "s": "e"}])).await?;
            ctx.append(&t, "a4", json!([{"id": 6, "s": "f"}])).await
        }
        _ => Err(format!("unknown scenario {name}").into()),
    }
}

#[tokio::main]
async fn main() -> Res<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 4 {
        return Err("usage: iceberg-rust-driver <warehouse-uri> <scenario> <out.json>".into());
    }
    let (warehouse, name, out) = (&args[1], &args[2], &args[3]);

    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(DriveLetterFsFactory))
        .load("ew", [(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse.clone())].into())
        .await?;
    let ns = NamespaceIdent::new("db".into());
    catalog.create_namespace(&ns, Default::default()).await?;
    let ctx = Ctx { catalog, ns };

    let written = scenario(&ctx, name).await?;
    let location = written.metadata_location().ok_or("no metadata location")?.to_string();

    // Read back as a fresh reader would: from the metadata file alone.
    let table = StaticTable::from_metadata_file(&location, TableIdent::new(ctx.ns.clone(), name.clone()), file_io())
        .await?
        .into_table();
    let mut scans = Map::new();
    for snapshot in table.metadata().snapshots() {
        scans.insert(snapshot.snapshot_id().to_string(), scan(&table, snapshot.snapshot_id()).await);
    }
    let result = json!({
        "metadata_location": location,
        "describe": describe(&table).await?,
        "scans": scans,
    });
    std::fs::write(out, serde_json::to_string_pretty(&result)?)?;
    Ok(())
}
