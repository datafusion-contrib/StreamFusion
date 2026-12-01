use arrow::array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringArray,
};
use criterion::{criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion, Throughput};
use std::sync::Arc;
use streamfusion::bench::CalcProgram;
use streamfusion_benchmark_support::{header, measure, report, CountingAllocator};
use streamfusion_bridge::timestamp::timestamps_from_millis;
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;
#[derive(Clone)]
enum Arg {
    Column(i64),
    String(&'static str),
    Integer(i64),
    Int32(i32),
    Double(f64),
}
#[derive(Clone)]
struct Plan {
    name: String,
    kind: i64,
    op: i64,
    args: Vec<Arg>,
}
impl Plan {
    fn compile(&self) -> CalcProgram {
        let mut kinds = vec![self.kind];
        let mut payload = vec![self.op];
        let mut children = vec![self.args.len() as i64];
        let mut longs = Vec::new();
        let mut doubles = Vec::new();
        let mut strings = Vec::new();
        for arg in &self.args {
            children.push(0);
            match arg {
                Arg::Column(index) => {
                    kinds.push(0);
                    payload.push(*index);
                }
                Arg::String(text) => {
                    kinds.push(3);
                    payload.push(strings.len() as i64);
                    strings.push(Some((*text).into()));
                }
                Arg::Integer(value) => {
                    kinds.push(1);
                    payload.push(longs.len() as i64);
                    longs.push(*value);
                }
                Arg::Int32(value) => {
                    kinds.push(7);
                    payload.push(longs.len() as i64);
                    longs.push(i64::from(*value));
                }
                Arg::Double(value) => {
                    kinds.push(2);
                    payload.push(doubles.len() as i64);
                    doubles.push(*value);
                }
            }
        }
        CalcProgram::new(kinds, payload, children, longs, doubles, strings)
    }
}
fn plans() -> Vec<Plan> {
    use Arg::*;
    let mut plans = Vec::new();
    let mut add = |name: &str, kind, op, args| {
        plans.push(Plan {
            name: name.into(),
            kind,
            op,
            args,
        })
    };
    for op in [0, 1, 2, 3, 4, 10, 11, 12, 13, 14, 15] {
        add(
            &format!("numeric/op={op}"),
            6,
            op,
            vec![Column(0), Integer(3)],
        );
    }
    for op in [5, 30, 31, 62] {
        add(&format!("numeric/op={op}"), 6, op, vec![Column(0)]);
    }
    for op in [20, 21] {
        add(
            &format!("boolean/op={op}"),
            6,
            op,
            vec![Column(3), Column(3)],
        );
    }
    for op in [22, 32, 33, 34, 35] {
        add(&format!("boolean/op={op}"), 6, op, vec![Column(3)]);
    }
    for op in [50, 51, 52, 54, 59, 60, 61, 95, 96, 97, 98, 99, 143] {
        add(&format!("text/op={op}"), 6, op, vec![Column(2)]);
    }
    add("like", 6, 56, vec![Column(2), String("%alpha%")]);
    add("position", 6, 57, vec![String("alpha"), Column(2)]);
    add(
        "replace",
        6,
        58,
        vec![Column(2), String("alpha"), String("beta")],
    );
    add("repeat", 6, 66, vec![Column(2), Integer(3)]);
    add("concat", 6, 93, vec![Column(2), String("suffix")]);
    add("concat_ws", 6, 94, vec![String("|"), Column(2), Column(2)]);
    for op in [63, 64, 72, 73, 74, 75, 76, 77, 78, 79, 80] {
        add(&format!("floating/op={op}"), 6, op, vec![Column(1)]);
    }
    add("power", 6, 71, vec![Column(1), Double(2.0)]);
    add("round", 6, 84, vec![Column(1), Integer(2)]);
    add("date_format", 6, 86, vec![Column(4), String("%Y-%m-%d")]);
    add(
        "date_format_ltz",
        6,
        90,
        vec![Column(4), String("%Y-%m-%d"), String("America/New_York")],
    );
    add("extract", 6, 89, vec![Column(4), String("year")]);
    add(
        "extract_ltz",
        6,
        91,
        vec![Column(4), String("year"), String("America/New_York")],
    );
    add(
        "regexp_extract",
        6,
        88,
        vec![Column(2), String("(alpha)"), Integer(1)],
    );
    add("timestamp_from_millis", 6, 87, vec![Column(0)]);
    add("interval_scale", 6, 92, vec![Column(0), Integer(3)]);
    add("case", 6, 40, vec![Column(3), Column(2), String("else")]);
    add("narrow_integer", 18, 2, vec![Column(0)]);
    add("widen_float", 11, 5, vec![Column(0)]);
    plans
}
fn expressions(c: &mut Criterion) {
    header();
    let mut group = c.benchmark_group("engine/calc_expressions");
    for rows in [16, 1024, 16384] {
        for unicode in [false, true] {
            let text = if unicode {
                "é中🙂 alpha".repeat(24)
            } else {
                "alpha xyz".repeat(32)
            };
            let ints = Int64Array::from_iter((0..rows).map(|i| (i % 7 != 0).then_some(i as i64)));
            let input = RecordBatch::try_from_iter(vec![
                ("integer", Arc::new(ints.clone()) as ArrayRef),
                (
                    "float",
                    Arc::new(Float64Array::from_iter(
                        (0..rows).map(|i| (i % 7 != 0).then_some((i % 100) as f64 / 100.0)),
                    )) as ArrayRef,
                ),
                (
                    "text",
                    Arc::new(StringArray::from_iter(
                        (0..rows).map(|i| (i % 7 != 0).then_some(text.as_str())),
                    )) as ArrayRef,
                ),
                (
                    "boolean",
                    Arc::new(BooleanArray::from_iter(
                        (0..rows).map(|i| (i % 7 != 0).then_some(i % 2 == 0)),
                    )) as ArrayRef,
                ),
                (
                    "timestamp",
                    Arc::new(timestamps_from_millis(&ints)) as ArrayRef,
                ),
            ])
            .unwrap();
            group.throughput(Throughput::Elements(rows as u64));
            for plan in plans() {
                let mut operator = plan.compile();
                operator.run(input.clone());
                let label = format!("{}/{rows}/unicode={unicode}", plan.name);
                let (output, allocations) = measure(|| operator.run(input.clone()));
                assert_eq!(output.num_rows(), rows);
                report(&label, input.columns(), output.columns(), allocations);
                group.bench_function(BenchmarkId::from_parameter(&label), |b| {
                    b.iter(|| {
                        std::hint::black_box(operator.run(std::hint::black_box(input.clone())))
                    })
                });
                let label = format!(
                    "compile_and_first_batch/{}/{rows}/unicode={unicode}",
                    plan.name
                );
                let mut cold = plan.compile();
                let (output, allocations) = measure(|| cold.run(input.clone()));
                report(&label, input.columns(), output.columns(), allocations);
                group.bench_function(BenchmarkId::from_parameter(label), |b| {
                    b.iter_batched_ref(
                        || plan.compile(),
                        |operator| std::hint::black_box(operator.run(input.clone())),
                        BatchSize::LargeInput,
                    )
                });
            }
        }
    }
    group.finish();
}
fn decimal_division(c: &mut Criterion) {
    let mut group = c.benchmark_group("engine/decimal_division");
    for rows in [256, 4096] {
        for wide in [false, true] {
            let input = RecordBatch::try_from_iter(vec![
                (
                    "sum",
                    Arc::new(
                        Decimal128Array::from_iter(
                            (0..rows).map(|i| (i % 7 != 0).then_some((i as i128 + 1) * 99999)),
                        )
                        .with_precision_and_scale(38, 2)
                        .unwrap(),
                    ) as ArrayRef,
                ),
                (
                    "count",
                    Arc::new(
                        Decimal128Array::from_iter((0..rows).map(|i| {
                            Some(if wide {
                                10_i128.pow(37) + i as i128
                            } else {
                                i as i128 + 1
                            })
                        }))
                        .with_precision_and_scale(38, 0)
                        .unwrap(),
                    ) as ArrayRef,
                ),
            ])
            .unwrap();
            let mut operator = CalcProgram::new(
                vec![20, 0, 0],
                vec![3806, 0, 1],
                vec![2, 0, 0],
                vec![],
                vec![],
                vec![],
            );
            assert_eq!(operator.run(input.clone()).num_rows(), rows);
            group.throughput(Throughput::Elements(rows as u64));
            group.bench_function(format!("rows={rows}/wide_divisor={wide}"), |b| {
                b.iter(|| std::hint::black_box(operator.run(std::hint::black_box(input.clone()))))
            });
        }
    }
    group.finish();
}
fn integer_literal_division(c: &mut Criterion) {
    let mut group = c.benchmark_group("engine/integer_literal_division");
    for rows in [16, 1024, 16384] {
        for null_every in [0, 7] {
            let numerator = Int32Array::from_iter((0..rows).map(|row| {
                (null_every == 0 || row % null_every != 0).then_some(row as i32 % 60 - 30)
            }));
            let input = RecordBatch::try_from_iter(vec![
                ("minutes", Arc::new(numerator.clone()) as ArrayRef),
                (
                    "divisor",
                    Arc::new(Int32Array::from(vec![15; rows])) as ArrayRef,
                ),
            ])
            .unwrap();
            let expected = Int32Array::from_iter(numerator.iter().map(|v| v.map(|v| v / 15)));
            group.throughput(Throughput::Elements(rows as u64));
            for (name, operand, operand_value) in [("literal", 7, 0), ("column", 0, 1)] {
                let mut operator = CalcProgram::new(
                    vec![6, 0, operand],
                    vec![3, 0, operand_value],
                    vec![2, 0, 0],
                    vec![15],
                    vec![],
                    vec![],
                );
                operator.run(input.clone());
                let (output, allocations) = measure(|| operator.run(input.clone()));
                assert_eq!(output.column(0).as_ref(), &expected);
                let label = format!("{name}/rows={rows}/null_every={null_every}");
                report(&label, input.columns(), output.columns(), allocations);
                group.bench_function(label, |b| {
                    b.iter(|| {
                        std::hint::black_box(operator.run(std::hint::black_box(input.clone())))
                    })
                });
            }
        }
    }
    group.finish();
}

fn case_concat(c: &mut Criterion) {
    let mut group = c.benchmark_group("engine/case_concat");
    for rows in [16, 1024, 16384] {
        for width in [16, 256] {
            let host_text = "h".repeat(width);
            let path_text = "/".repeat(width);
            let message_text = "payload ".repeat(16);
            let host = StringArray::from_iter(
                (0..rows).map(|row| (row % 17 != 0).then_some(host_text.as_str())),
            );
            let path = StringArray::from_iter(
                (0..rows).map(|row| (row % 19 != 0).then_some(path_text.as_str())),
            );
            let message = StringArray::from_iter(
                (0..rows).map(|row| (row % 23 != 0).then_some(message_text.as_str())),
            );
            let predicate =
                BooleanArray::from_iter((0..rows).map(|row| Some(row % 11 == 0 || row % 13 == 0)));
            let expected = StringArray::from_iter((0..rows).map(|row| {
                let message = (!message.is_null(row)).then(|| message.value(row))?;
                if predicate.value(row) {
                    return Some(message.to_owned());
                }
                let host = (!host.is_null(row)).then(|| host.value(row))?;
                let path = (!path.is_null(row)).then(|| path.value(row))?;
                Some(format!("{host},{path},{message}"))
            }));
            let input = RecordBatch::try_from_iter(vec![
                ("predicate", Arc::new(predicate) as ArrayRef),
                ("message", Arc::new(message) as ArrayRef),
                ("host", Arc::new(host) as ArrayRef),
                ("path", Arc::new(path) as ArrayRef),
            ])
            .unwrap();
            let mut operator = CalcProgram::new(
                vec![6, 0, 0, 6, 0, 3, 0, 3, 0],
                vec![40, 0, 1, 93, 2, 0, 3, 0, 1],
                vec![3, 0, 0, 5, 0, 0, 0, 0, 0],
                vec![],
                vec![],
                vec![Some(",".into())],
            );
            operator.run(input.clone());
            let (output, allocations) = measure(|| operator.run(input.clone()));
            assert_eq!(output.column(0).as_ref(), &expected);
            let label = format!("rows={rows}/width={width}");
            report(&label, input.columns(), output.columns(), allocations);
            group.throughput(Throughput::Elements(rows as u64));
            group.bench_function(label, |b| {
                b.iter(|| std::hint::black_box(operator.run(std::hint::black_box(input.clone()))))
            });
        }
    }
    group.finish();
}

fn projection_text(c: &mut Criterion) {
    #[cfg(target_arch = "x86_64")]
    eprintln!(
        "PROJECTION_RUNTIME_AVX2={}",
        std::is_x86_feature_detected!("avx2")
    );
    #[cfg(not(target_arch = "x86_64"))]
    eprintln!("PROJECTION_RUNTIME_AVX2=unavailable_on_this_architecture");

    let mut group = c.benchmark_group("engine/projection_text");
    let column = |index| (0, index, 0);
    let call = |op, count| (6, op, count);
    let blank = |index| {
        [
            call(14, 2),
            call(52, 1),
            call(54, 1),
            column(index),
            (7, 0, 0),
        ]
    };
    let compile = |nodes: &[(i64, i64, i64)]| {
        CalcProgram::new(
            nodes.iter().map(|&(kind, _, _)| kind).collect(),
            nodes.iter().map(|&(_, value, _)| value).collect(),
            nodes.iter().map(|&(_, _, children)| children).collect(),
            vec![0],
            vec![],
            vec![Some(",".into())],
        )
    };

    for rows in [1024, 16384] {
        for width in [16, 33, 256] {
            let host_text = "h".repeat(width);
            let path_text = format!("/{}", "p".repeat(width));
            let spaces = " ".repeat(width);
            let late_hit = format!("{}x", " ".repeat(width - 1));
            let host = StringArray::from_iter((0..rows).map(|row| match row % 13 {
                0 => None,
                1 => Some(""),
                2 => Some(spaces.as_str()),
                3 => Some(late_hit.as_str()),
                4 => Some("\t"),
                5 => Some("\u{a0}界"),
                _ => Some(host_text.as_str()),
            }));
            let path = StringArray::from_iter((0..rows).map(|row| match row % 19 {
                0 => None,
                1 => Some(spaces.as_str()),
                _ => Some(path_text.as_str()),
            }));
            let message = StringArray::from_iter(
                (0..rows).map(|row| (row % 23 != 0).then_some("received log line")),
            );
            let host_blank = BooleanArray::from_iter(
                host.iter()
                    .map(|s| s.map(|s| s.trim_matches(' ').is_empty())),
            );
            let path_blank = BooleanArray::from_iter(
                path.iter()
                    .map(|s| s.map(|s| s.trim_matches(' ').is_empty())),
            );
            let either_blank =
                BooleanArray::from_iter(host_blank.iter().zip(path_blank.iter()).map(
                    |(host, path)| match (host, path) {
                        (Some(true), _) | (_, Some(true)) => Some(true),
                        (Some(false), Some(false)) => Some(false),
                        _ => None,
                    },
                ));
            let use_message = BooleanArray::from_iter(
                host_blank
                    .iter()
                    .zip(path_blank.iter())
                    .map(|(host, path)| Some(host.unwrap_or(true) || path.unwrap_or(true))),
            );
            let guard = [call(21, 2), call(21, 2), call(30, 1), column(0)]
                .into_iter()
                .chain(blank(0))
                .chain([call(21, 2), call(30, 1), column(1)])
                .chain(blank(1))
                .collect::<Vec<_>>();
            let cases = [
                (
                    "is_null",
                    compile(&[call(30, 1), column(0)]),
                    Arc::new(BooleanArray::from_iter(
                        host.iter().map(|s| Some(s.is_none())),
                    )) as ArrayRef,
                ),
                (
                    "or",
                    compile(&[call(21, 2), column(3), column(4)]),
                    Arc::new(either_blank),
                ),
                (
                    "trim",
                    compile(&[call(54, 1), column(0)]),
                    Arc::new(StringArray::from_iter(
                        host.iter().map(|s| s.map(|s| s.trim_matches(' '))),
                    )),
                ),
                (
                    "char_length",
                    compile(&[call(52, 1), column(0)]),
                    Arc::new(Int32Array::from_iter(
                        host.iter().map(|s| s.map(|s| s.chars().count() as i32)),
                    )),
                ),
                ("blank", compile(&blank(0)), Arc::new(host_blank.clone())),
                ("guard", compile(&guard), Arc::new(use_message.clone())),
                (
                    "case",
                    compile(&[call(40, 3), column(5), column(2), column(0)]),
                    Arc::new(StringArray::from_iter(
                        message.iter().zip(host.iter()).enumerate().map(
                            |(row, (message, host))| {
                                if use_message.value(row) {
                                    message
                                } else {
                                    host
                                }
                            },
                        ),
                    )),
                ),
                (
                    "concat",
                    compile(&[
                        call(93, 5),
                        column(0),
                        (3, 0, 0),
                        column(1),
                        (3, 0, 0),
                        column(2),
                    ]),
                    Arc::new(StringArray::from_iter(
                        host.iter().zip(path.iter()).zip(message.iter()).map(
                            |((host, path), message)| {
                                Some(format!("{},{},{}", host?, path?, message?))
                            },
                        ),
                    )),
                ),
            ];
            let batch = RecordBatch::try_from_iter(vec![
                ("host", Arc::new(host) as ArrayRef),
                ("path", Arc::new(path) as ArrayRef),
                ("message", Arc::new(message) as ArrayRef),
                ("host_blank", Arc::new(host_blank) as ArrayRef),
                ("path_blank", Arc::new(path_blank) as ArrayRef),
                ("use_message", Arc::new(use_message) as ArrayRef),
            ])
            .unwrap();
            group.throughput(Throughput::Elements(rows as u64));
            for (name, mut operator, expected) in cases {
                operator.run(batch.clone());
                let (output, allocations) = measure(|| operator.run(batch.clone()));
                assert_eq!(output.column(0).as_ref(), expected.as_ref(), "{name}");
                let label = format!("{name}/rows={rows}/width={width}");
                report(&label, batch.columns(), output.columns(), allocations);
                group.bench_function(label, |b| {
                    b.iter(|| {
                        std::hint::black_box(operator.run(std::hint::black_box(batch.clone())))
                    })
                });
            }
        }
    }
    group.finish();
}

fn string_literal_bounds(c: &mut Criterion) {
    use Arg::{Column, Int32, String as Text};
    let mut group = c.benchmark_group("engine/string_literal_bounds");
    for rows in [16, 1024, 16384] {
        let padded = StringArray::from_iter(
            (0..rows).map(|row| (row % 7 != 0).then(|| (row % 60).to_string())),
        );
        let timestamps = StringArray::from_iter(
            (0..rows).map(|row| (row % 7 != 0).then(|| format!("2026113020{:02}00", row % 60))),
        );
        let inputs = RecordBatch::try_from_iter(vec![
            ("timestamp", Arc::new(timestamps.clone()) as ArrayRef),
            ("minutes", Arc::new(padded.clone()) as ArrayRef),
        ])
        .unwrap();
        group.throughput(Throughput::Elements(rows as u64));
        for (name, op, args, expected) in [
            (
                "substring_date",
                125,
                vec![Column(0), Int32(0), Int32(8)],
                StringArray::from_iter(timestamps.iter().map(|value| value.map(|s| &s[..8]))),
            ),
            (
                "substring_hour",
                125,
                vec![Column(0), Int32(9), Int32(2)],
                StringArray::from_iter(timestamps.iter().map(|value| value.map(|s| &s[8..10]))),
            ),
            (
                "substring_minute",
                125,
                vec![Column(0), Int32(11), Int32(2)],
                StringArray::from_iter(timestamps.iter().map(|value| value.map(|s| &s[10..12]))),
            ),
            (
                "lpad_minute",
                128,
                vec![Column(1), Int32(2), Text("0")],
                StringArray::from_iter(
                    padded.iter().map(|value| value.map(|s| format!("{s:0>2}"))),
                ),
            ),
        ] {
            let mut operator = Plan {
                name: name.into(),
                kind: 6,
                op,
                args,
            }
            .compile();
            operator.run(inputs.clone());
            let (output, allocations) = measure(|| operator.run(inputs.clone()));
            assert_eq!(output.column(0).as_ref(), &expected);
            let label = format!("{name}/rows={rows}");
            report(&label, inputs.columns(), output.columns(), allocations);
            group.bench_function(label, |b| {
                b.iter(|| std::hint::black_box(operator.run(std::hint::black_box(inputs.clone()))))
            });
        }
    }
    group.finish();
}

fn minute_casts_and_arithmetic(c: &mut Criterion) {
    use Arg::{Column, Int32};
    let mut group = c.benchmark_group("engine/minute_casts_and_arithmetic");
    for rows in [1024, 16384] {
        let dense = StringArray::from_iter((0..rows).map(|row| Some(format!("{:02}", row % 60))));
        let mixed = StringArray::from_iter((0..rows).map(|row| match row % 7 {
            0 => None,
            1 => Some(" -5.1 ".into()),
            _ => Some(format!("{:02}", row % 60)),
        }));
        let integers = Int32Array::from_iter((0..rows).map(|row| {
            (row % 7 != 0).then_some(match row % 29 {
                0 => i32::MIN,
                1 => i32::MAX,
                _ => row as i32 % 120 - 60,
            })
        }));
        let batch = RecordBatch::try_from_iter(vec![
            ("dense", Arc::new(dense) as ArrayRef),
            ("mixed", Arc::new(mixed) as ArrayRef),
            ("integers", Arc::new(integers.clone()) as ArrayRef),
        ])
        .unwrap();
        let plan = |name: &str, kind, op, args| {
            Plan {
                name: name.into(),
                kind,
                op,
                args,
            }
            .compile()
        };
        let bucket = CalcProgram::new(
            vec![6, 6, 0, 7, 7],
            vec![2, 3, 2, 0, 0],
            vec![2, 2, 0, 0, 0],
            vec![15],
            vec![],
            vec![],
        );
        let planner_bucket = CalcProgram::new(
            vec![18, 6, 18, 6, 0, 7, 7],
            vec![2, 2, 2, 3, 2, 0, 0],
            vec![1, 2, 1, 2, 0, 0, 0],
            vec![15],
            vec![],
            vec![],
        );
        group.throughput(Throughput::Elements(rows as u64));
        for (name, mut operator, expected) in [
            (
                "parse_two_digits",
                plan("parse_two_digits", 33, 2, vec![Column(0)]),
                Arc::new(Int32Array::from_iter(
                    (0..rows).map(|row| Some(row as i32 % 60)),
                )) as ArrayRef,
            ),
            (
                "parse_mixed",
                plan("parse_mixed", 33, 2, vec![Column(1)]),
                Arc::new(Int32Array::from_iter((0..rows).map(|row| match row % 7 {
                    0 => None,
                    1 => Some(-5),
                    _ => Some(row as i32 % 60),
                }))),
            ),
            (
                "format_integer",
                plan("format_integer", 34, i64::from(i32::MAX), vec![Column(2)]),
                Arc::new(StringArray::from_iter(
                    integers.iter().map(|v| v.map(|v| v.to_string())),
                )),
            ),
            (
                "multiply_literal",
                plan("multiply_literal", 6, 2, vec![Column(2), Int32(15)]),
                Arc::new(Int32Array::from_iter(
                    integers.iter().map(|v| v.map(|v| v.wrapping_mul(15))),
                )),
            ),
            (
                "divide_multiply_literal",
                bucket,
                Arc::new(Int32Array::from_iter(
                    integers.iter().map(|v| v.map(|v| v / 15 * 15)),
                )),
            ),
            (
                "divide_multiply_planner",
                planner_bucket,
                Arc::new(Int32Array::from_iter(
                    integers.iter().map(|v| v.map(|v| v / 15 * 15)),
                )),
            ),
        ] {
            operator.run(batch.clone());
            let (output, allocations) = measure(|| operator.run(batch.clone()));
            assert_eq!(output.column(0).as_ref(), expected.as_ref());
            let label = format!("{name}/rows={rows}");
            report(&label, batch.columns(), output.columns(), allocations);
            group.bench_function(label, |b| {
                b.iter(|| std::hint::black_box(operator.run(std::hint::black_box(batch.clone()))))
            });
        }
    }
    group.finish();
}

fn numeric_casts(c: &mut Criterion) {
    let mut group = c.benchmark_group("engine/numeric_casts");
    for rows in [16, 1024, 16384] {
        for null_every in [0, 7] {
            for cardinality in [4, rows] {
                let valid = |i: usize| null_every == 0 || i % null_every != 0;
                let text: Vec<_> = (0..rows)
                    .map(|i| format!("{}.125", i % cardinality))
                    .collect();
                let cases: Vec<(&str, ArrayRef, i64)> = vec![
                    (
                        "FLOAT_DECIMAL10_1",
                        Arc::new(Float32Array::from_iter(
                            (0..rows).map(|i| valid(i).then_some((i % cardinality) as f32 / 10.0)),
                        )),
                        2001,
                    ),
                    (
                        "DOUBLE_DECIMAL15_4",
                        Arc::new(Float64Array::from_iter(
                            (0..rows).map(|i| valid(i).then_some((i % cardinality) as f64 / 10.0)),
                        )),
                        2504,
                    ),
                    (
                        "DOUBLE_DECIMAL38_4",
                        Arc::new(Float64Array::from_iter(
                            (0..rows).map(|i| valid(i).then_some((i % cardinality) as f64 / 10.0)),
                        )),
                        4804,
                    ),
                    (
                        "CHAR_DOUBLE",
                        Arc::new(StringArray::from_iter(
                            (0..rows).map(|i| valid(i).then_some(text[i].as_str())),
                        )),
                        3,
                    ),
                ];
                for (name, values, target) in cases {
                    // No JVM exists in this fixture. A missed fast path fails instead of timing
                    // a different implementation, while the full-job benchmark retains JNI edges.
                    let mut operator = CalcProgram::new(
                        vec![42, 0],
                        vec![0, 0],
                        vec![1, 0],
                        vec![-1, target],
                        vec![],
                        vec![],
                    );
                    let input = RecordBatch::try_from_iter(vec![("value", values)]).unwrap();
                    assert_eq!(operator.run(input.clone()).num_rows(), rows);
                    group.throughput(Throughput::Elements(rows as u64));
                    let label =
                        format!("{name}/{rows}/null_every={null_every}/cardinality={cardinality}");
                    let (output, allocations) = measure(|| operator.run(input.clone()));
                    report(&label, input.columns(), output.columns(), allocations);
                    group.bench_function(label, |b| {
                        b.iter(|| {
                            std::hint::black_box(operator.run(std::hint::black_box(input.clone())))
                        })
                    });
                }
            }
        }
    }
    group.finish();
}
criterion_group!(
    benches,
    expressions,
    decimal_division,
    integer_literal_division,
    case_concat,
    projection_text,
    string_literal_bounds,
    minute_casts_and_arithmetic,
    numeric_casts
);
criterion_main!(benches);
