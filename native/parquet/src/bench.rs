//! Benchmark adapters around the production file encoder and decoder.
mod host_reader;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
pub use host_reader::HostDecoder;
pub fn encode(batch: &RecordBatch, selected: Option<&[usize]>) -> Vec<u8> {
    encode_with_int96(batch, selected, false)
}
pub fn encode_with_int96(batch: &RecordBatch, selected: Option<&[usize]>, int96: bool) -> Vec<u8> {
    let mut bytes = Vec::new();
    {
        let keys = if int96 {
            vec!["timestamp.int96".into()]
        } else {
            vec![]
        };
        let values = if int96 { vec!["true".into()] } else { vec![] };
        let mut encoder = crate::files::ParquetEncoder::new(
            &mut bytes,
            batch.schema(),
            &[],
            &keys,
            &values,
            false,
        );
        match selected {
            Some(rows) => encoder.write_selected(batch, rows),
            None => encoder.write(batch),
        }
        encoder.finish();
    }
    bytes
}
pub fn encode_legacy_binary(
    declared_schema: &SchemaRef,
    batch: &RecordBatch,
    selected: &[usize],
) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut encoder = crate::files::ParquetEncoder::new(
        &mut bytes,
        declared_schema.clone(),
        &[],
        &[],
        &[],
        false,
    );
    encoder.write_with_variable_binary_schema(batch, selected, 0, None);
    encoder.finish();
    drop(encoder);
    bytes
}
/// Times the production encoder and Java-owned output drain after Arrow input is ready.
pub fn measure_legacy_binary_with_java_output(
    env: &mut jni::JNIEnv,
    output: jni::objects::JObject,
    schema: &SchemaRef,
    batch: &RecordBatch,
    repeats: usize,
) -> std::time::Duration {
    let chunk = env.new_byte_array(1 << 20).expect("Parquet output chunk");
    let output =
        crate::files::JniParquetOutput::new(env, output, chunk).expect("Parquet Java output");
    let mut encoder =
        crate::files::ParquetEncoder::new(output, schema.clone(), &[], &[], &[], false);
    let start = std::time::Instant::now();
    for _ in 0..repeats {
        encoder.write_with_variable_binary_schema(batch, &[], 0, None);
    }
    encoder.finish();
    start.elapsed()
}

pub fn decode(bytes: &[u8], batch_rows: usize) -> Vec<RecordBatch> {
    crate::reader::decode_for_benchmark(bytes, batch_rows)
}
