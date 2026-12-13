use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use hudi_core::write::{
    AppendHandle, CreateHandle, MergeHandle, ParquetFileWriter, WriteHandleBuilder,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const ROWS: usize = 131_072;
const FIRST: &str = "20261201000000000";
const NEXT: &str = "20261201000000001";

fn group<H>(
    builder: WriteHandleBuilder<H>,
    schema: &Arc<Schema>,
    table: &str,
    instant: &str,
) -> WriteHandleBuilder<H> {
    builder
        .with_data_schema(schema.clone())
        .with_instant_time(instant)
        .with_partition_path("p=1")
        .with_file_id("group-0")
        .with_write_token("0-1-0")
        .with_task_partition_id(0)
        .with_resolved_options([
            ("hoodie.table.name", "profile"),
            ("hoodie.table.type", table),
            ("hoodie.table.version", "9"),
            ("hoodie.record.merge.mode", "EVENT_TIME_ORDERING"),
            ("hoodie.table.ordering.fields", "time"),
        ])
}

fn payload(key_offset: usize) -> Result<RecordBatch> {
    let keys =
        StringArray::from_iter_values((0..ROWS).map(|row| format!("key-{:08}", row % key_offset)));
    let values = StringArray::from_iter_values(
        (0..ROWS).map(|row| format!("value-{:08}-{:08}", row, row.wrapping_mul(1_664_525))),
    );
    let times = Int64Array::from_iter_values(0..ROWS as i64);
    Ok(RecordBatch::try_from_iter([
        ("_hoodie_record_key", Arc::new(keys) as ArrayRef),
        ("value", Arc::new(values) as ArrayRef),
        ("time", Arc::new(times) as ArrayRef),
    ])?)
}

fn profile() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let root = std::path::PathBuf::from(args.next().ok_or("expected scratch directory")?);
    let mode = args
        .next()
        .ok_or("expected append, duplicate, create, merge or parquet")?;
    let chunk: usize = args.next().ok_or("expected batch size")?.parse()?;
    let repetitions: u32 = args.next().ok_or("expected repetitions")?.parse()?;
    if chunk == 0 || repetitions == 0 {
        return Err("batch size and repetitions must be positive".into());
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Utf8, false),
        Field::new("time", DataType::Int64, false),
    ]));
    let batch = payload(if mode == "duplicate" { ROWS / 2 } else { ROWS })?;
    let batches: Vec<_> = (0..ROWS)
        .step_by(chunk)
        .map(|offset| batch.slice(offset, chunk.min(ROWS - offset)))
        .collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;

    runtime.block_on(async {
        let mut elapsed = Vec::with_capacity(repetitions as usize);
        let mut last_bytes = 0;
        for repetition in 0..=repetitions {
            let table = tempfile::Builder::new().prefix("hudi-profile-").tempdir_in(&root)?;
            let path = table.path();
            let uri = path.to_str().ok_or("scratch directory must be UTF-8")?;
            let mut previous = String::new();
            if mode == "merge" {
                let mut base = group(CreateHandle::builder(uri), &schema, "COPY_ON_WRITE", FIRST).build()?;
                for batch in &batches {
                    base.write(batch).await?;
                }
                previous = base.path().to_owned();
                base.close().await?;
            }

            let start = Instant::now();
            last_bytes = match mode.as_str() {
                "append" | "duplicate" => {
                    let mut handle = group(AppendHandle::builder(uri), &schema, "MERGE_ON_READ", NEXT).with_log_version(1).build()?;
                    for batch in &batches {
                        handle.write(batch).await?;
                    }
                    let output = path.join(handle.path());
                    handle.close().await?;
                    std::fs::metadata(output)?.len()
                }
                "merge" => {
                    let mut handle = group(MergeHandle::builder(uri), &schema, "COPY_ON_WRITE", NEXT)
                        .with_file_slice(Some(&previous), &[]).build()?;
                    for batch in &batches {
                        handle.write(batch).await?;
                    }
                    let output = path.join(handle.path());
                    handle.close().await?;
                    std::fs::metadata(output)?.len()
                }
                "create" => {
                    let mut handle = group(CreateHandle::builder(uri), &schema, "COPY_ON_WRITE", NEXT).build()?;
                    for batch in &batches {
                        handle.write(batch).await?;
                    }
                    let output = path.join(handle.path());
                    handle.close().await?;
                    std::fs::metadata(output)?.len()
                }
                "parquet" => {
                    let mut writer = ParquetFileWriter::for_log_block(batch.schema()).build()?;
                    for batch in &batches {
                        writer.write(batch)?;
                    }
                    writer.finish()?.bytes().len() as u64
                }
                _ => return Err(format!("unknown profile mode: {mode}").into()),
            };
            if repetition != 0 {
                elapsed.push(start.elapsed());
            }
        }
        elapsed.sort_unstable();
        let total: Duration = elapsed.iter().copied().sum();
        println!(
            "{mode}: {ROWS} input rows, batch {chunk}, median {:.2} ms, mean {:.2} ms, {last_bytes} bytes ({repetitions} measured runs)",
            elapsed[elapsed.len() / 2].as_secs_f64() * 1000.0,
            total.as_secs_f64() * 1000.0 / f64::from(repetitions)
        );
        Ok(())
    })
}

fn main() {
    profile().unwrap();
}
