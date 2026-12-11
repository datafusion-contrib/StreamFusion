//! Paired Flink 2.2 and native Calc JSON-to-VARIANT timers.
use arrow::array::{Array, BinaryArray, StringArray, StructArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use jni::objects::{JDoubleArray, JValue};
use std::fmt::Write;
use std::{hint::black_box, sync::Arc, time::Instant};
use streamfusion::bench::CalcProgram;

fn document(row: usize, fields: usize) -> String {
    let mut result = String::from("{");
    for field in 0..fields {
        if field > 0 {
            result.push(',');
        }
        write!(
            result,
            r#""f{field}":[{},"漢😀",true]"#,
            (row + field) % 127
        )
        .unwrap();
    }
    result.push('}');
    result
}

fn consume(bytes: &[u8]) -> i64 {
    bytes.len() as i64 + i64::from(bytes[0]) + i64::from(bytes[bytes.len() - 1])
}

fn checksum(batch: &RecordBatch) -> i64 {
    let result = batch
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let values = result
        .column(0)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let metadata = result
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    values
        .iter()
        .zip(metadata.iter())
        .map(|(value, meta)| match (value, meta) {
            (Some(value), Some(meta)) => consume(value) + consume(meta),
            (None, None) => -1,
            _ => panic!("VARIANT value and metadata must have the same validity"),
        })
        .sum()
}

fn main() {
    let mut args = std::env::args().skip(1);
    let rows = args.next().map_or(1024, |v| v.parse().unwrap());
    let fields = args.next().map_or(4, |v| v.parse().unwrap());
    let loops = args.next().map_or(128, |v| v.parse().unwrap());
    let warmup = args.next().map_or(6, |v| v.parse().unwrap());
    let runs = args.next().map_or(7, |v| v.parse().unwrap());
    let cached = args.next().is_none_or(|v| v != "bytes");
    let input =
        StringArray::from_iter((0..rows).map(|row| (row % 7 != 0).then(|| document(row, fields))));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)])),
        vec![Arc::new(input)],
    )
    .unwrap();
    let mut calc = CalcProgram::new(vec![6, 0], vec![258, 0], vec![1, 0], vec![], vec![], vec![]);
    let expected = checksum(&calc.run(batch.clone())) * i64::from(loops);
    let classpath = format!(
        "-Djava.class.path={}",
        std::env::var("SF_NATIVE_BENCH_CLASSPATH").unwrap()
    );
    let options = jni::InitArgsBuilder::new()
        .version(jni::JNIVersion::V8)
        .option(&classpath)
        .option("-Xmx1g")
        .build()
        .unwrap();
    let vm = jni::JavaVM::new(options).unwrap();
    let mut env = vm.attach_current_thread().unwrap();
    let class = "tech/streamfusion/VariantJsonBenchmarkFunctions";
    let prepared = env.call_static_method(
        class,
        "prepare",
        "(IIZZ)V",
        &[
            JValue::Int(rows.try_into().unwrap()),
            JValue::Int(fields.try_into().unwrap()),
            JValue::Bool(1),
            JValue::Bool(cached.into()),
        ],
    );
    if prepared.is_err() {
        env.exception_describe().unwrap();
    }
    prepared.unwrap();
    for trial in 0..warmup + runs {
        for engine in (0..2).map(|turn| (trial + turn) % 2) {
            let (label, elapsed, actual) = if engine == 0 {
                let result =
                    env.call_static_method(class, "measure", "(I)[D", &[JValue::Int(loops)]);
                if result.is_err() {
                    env.exception_describe().unwrap();
                }
                let mut measured = [0.0; 2];
                let result = JDoubleArray::from(result.unwrap().l().unwrap());
                env.get_double_array_region(&result, 0, &mut measured)
                    .unwrap();
                env.delete_local_ref(result).unwrap();
                ("flink", measured[0] / 1e9, measured[1] as i64)
            } else {
                let start = Instant::now();
                let actual: i64 = (0..loops)
                    .map(|_| checksum(&black_box(calc.run(batch.clone()))))
                    .sum();
                ("native", start.elapsed().as_secs_f64(), actual)
            };
            assert_eq!(actual, expected);
            println!(
                "[variant-json] engine={label} trial={trial} warmup={} rows={} fields={fields} cached={cached} ns_per_row={:.3}",
                trial < warmup, rows * loops as usize, elapsed * 1e9 / (rows * loops as usize) as f64
            );
        }
    }
}
