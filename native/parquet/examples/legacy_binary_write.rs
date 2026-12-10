//! Compares released Flink RowData and native Arrow writing the same legacy BINARY values.
use arrow::array::{ArrayRef, BinaryArray, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use jni::objects::JValue;
use std::sync::Arc;
use streamfusion_parquet::bench::measure_legacy_binary_with_java_output;

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let rows: i32 = args.get(1).map_or(1024, |value| value.parse().unwrap());
    let width: i32 = args.get(2).map_or(264, |value| value.parse().unwrap());
    let repeats: i32 = args.get(3).map_or(64, |value| value.parse().unwrap());
    let classpath = std::env::var("SF_NATIVE_BENCH_CLASSPATH").expect("Flink test classpath");
    let property = format!("-Djava.class.path={classpath}");
    let jvm = jni::JavaVM::new(
        jni::InitArgsBuilder::new()
            .version(jni::JNIVersion::V8)
            .option(&property)
            .option("-Xmx1g")
            .build()
            .unwrap(),
    )
    .unwrap();
    let mut env = jvm.attach_current_thread().unwrap();
    let class = "tech/streamfusion/LegacyBinaryParquetBenchmark";
    env.call_static_method(
        class,
        "prepareRows",
        "(II)V",
        &[JValue::Int(rows), JValue::Int(width)],
    )
    .unwrap_or_else(|failure| {
        let _ = env.exception_describe();
        panic!("Preparing Flink rows: {failure}")
    });
    let bytes = BinaryArray::from_iter((0..rows).map(|row| {
        (row % 7 != 0).then(|| {
            (0..row % (width + 1))
                .map(|index| (row * 37 + index * 83) as u8)
                .collect::<Vec<_>>()
        })
    }));
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values((0..rows).map(i64::from))) as ArrayRef,
        ),
        ("b", Arc::new(bytes)),
    ])
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("b", DataType::FixedSizeBinary(4), true),
    ]));
    for trial in 0..13 {
        for engine in (0..2).map(|i| (i + trial) % 2) {
            let nanos = if engine == 0 {
                env.call_static_method(class, "measureRows", "(I)J", &[JValue::Int(repeats)])
                    .unwrap_or_else(|failure| {
                        let _ = env.exception_describe();
                        panic!("Flink Parquet writing: {failure}")
                    })
                    .j()
                    .unwrap() as u128
            } else {
                let output = env
                    .call_static_method(
                        class,
                        "output",
                        "()Lorg/apache/flink/core/fs/FSDataOutputStream;",
                        &[],
                    )
                    .unwrap()
                    .l()
                    .unwrap();
                let measured_output = env.new_local_ref(&output).unwrap();
                let elapsed = measure_legacy_binary_with_java_output(
                    &mut env,
                    measured_output,
                    &schema,
                    &batch,
                    repeats as usize,
                );
                assert!(
                    env.call_method(&output, "getPos", "()J", &[])
                        .unwrap()
                        .j()
                        .unwrap()
                        > 0
                );
                env.delete_local_ref(output).unwrap();
                elapsed.as_nanos()
            };
            println!(
                "legacy_binary_write,{rows},{width},{repeats},{trial},{},{},{nanos}",
                trial < 4,
                if engine == 0 { "flink" } else { "native" }
            );
        }
    }
}
