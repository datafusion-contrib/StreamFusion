use crate::expression_protocol::{certified_op, scalar_op, CastTarget, ExpressionKind};
use crate::*;
use arrow::datatypes::TimeUnit;
use streamfusion_bridge::string_cache::{is_string_cache_field, string_cache_index};

const STRING_CACHE_INPUT: &str = "streamfusion.java_string_cache.input";

fn expression_string_cache_position(schema: &SchemaRef, input: usize) -> Option<usize> {
    schema.fields().iter().position(|field| {
        is_string_cache_field(field)
            && field
                .metadata()
                .get(STRING_CACHE_INPUT)
                .and_then(|position| position.parse().ok())
                .or_else(|| string_cache_index(field.name()))
                == Some(input)
    })
}

fn encoded_field_type(encoded: &str) -> DataType {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .expect("Arrow schema encoding");
    let schema =
        arrow::ipc::convert::try_schema_from_ipc_buffer(&bytes).expect("encoded Arrow schema");
    assert_eq!(schema.fields().len(), 1, "encoded schema field count");
    schema.field(0).data_type().clone()
}

/// Builds a DataFusion expression from the JVM's pre-order encoding (ticket 19): `kinds`, `payload`,
/// and `child_counts` describe each node, with literals drawn from the typed pools by `payload`.
pub(crate) fn build_expr(
    schema: &SchemaRef,
    kinds: &[i64],
    payload: &[i64],
    child_counts: &[i64],
    longs: &[i64],
    doubles: &[f64],
    strings: &[Option<String>],
    cursor: &mut usize,
) -> datafusion::prelude::Expr {
    let node = *cursor;
    *cursor += 1;
    let arg = payload[node] as usize;
    let kind = ExpressionKind::from_code(kinds[node])
        .unwrap_or_else(|| panic!("unsupported expression kind: {}", kinds[node]));
    match kind {
        // Reference the column by its exact field name, not via `col()`, which parses its argument as
        // a SQL identifier and lower-cases an unquoted name — breaking a mixed-case column like the
        // Nexmark `dateTime` rowtime.
        ExpressionKind::InputRef => datafusion::prelude::Expr::Column(
            datafusion::common::Column::new_unqualified(schema.field(arg).name()),
        ),
        ExpressionKind::LitLong => logical_lit(longs[arg]),
        ExpressionKind::LitDouble => logical_lit(doubles[arg]),
        ExpressionKind::LitString => logical_lit(ScalarValue::Utf8(strings[arg].clone())),
        ExpressionKind::LitBool => logical_lit(longs[arg] != 0),
        // An untyped NULL; the surrounding expression's coercion (e.g. a CASE branch) types it.
        ExpressionKind::LitNull => datafusion::prelude::Expr::Literal(ScalarValue::Null, None),
        ExpressionKind::LitTypedNull => logical_lit(
            ScalarValue::try_from(&encoded_field_type(
                strings[arg].as_deref().expect("typed NULL schema"),
            ))
            .expect("typed NULL scalar type"),
        ),
        // Narrow integer literals carry their declared width so arithmetic evaluates in the same
        // type as the host (e.g. `int * 2` stays int32 and wraps), not a widened type.
        ExpressionKind::LitInt => logical_lit(longs[arg] as i32),
        ExpressionKind::LitSmall => logical_lit(longs[arg] as i16),
        ExpressionKind::LitTiny => logical_lit(longs[arg] as i8),
        // Likewise for FLOAT, which the host evaluates in single precision.
        ExpressionKind::LitFloat => logical_lit(doubles[arg] as f32),
        ExpressionKind::LitBinary => {
            // Binary literals use a length followed by bytes in the existing long pool; -1 is NULL.
            let length = longs[arg];
            logical_lit(ScalarValue::Binary((length >= 0).then(|| {
                longs[arg + 1..arg + 1 + length as usize]
                    .iter()
                    .map(|&byte| byte as u8)
                    .collect()
            })))
        }
        ExpressionKind::LitTimestamp => {
            let value = (longs[arg] != 0).then(|| {
                streamfusion_bridge::timestamp::TimestampValue::new(
                    longs[arg + 1],
                    longs[arg + 2] as u32,
                )
                .expect("timestamp literal")
            });
            logical_lit(ScalarValue::Struct(Arc::new(
                streamfusion_bridge::timestamp::timestamp_array([value]),
            )))
        }
        ExpressionKind::LitTemporal => {
            let value = (longs[arg + 1] != 0).then_some(longs[arg + 2]);
            logical_lit(match longs[arg] {
                9 => ScalarValue::Date32(value.map(|v| v as i32)),
                10 => ScalarValue::Time32Millisecond(value.map(|v| v as i32)),
                11 => ScalarValue::Struct(Arc::new(
                    streamfusion_bridge::timestamp::timestamp_array([value.map(|value| {
                        streamfusion_bridge::timestamp::TimestampValue::from_arrow(
                            value,
                            TimeUnit::Nanosecond,
                        )
                        .expect("legacy timestamp literal")
                    })]),
                )),
                12 => ScalarValue::Int32(value.map(|v| v as i32)),
                13 => ScalarValue::Int64(value),
                other => panic!("unsupported temporal literal type: {other}"),
            })
        }
        ExpressionKind::Clock => {
            let encoded = strings[arg].as_deref().expect("clock field and zone");
            let (field, zone) = encoded.split_once('|').expect("clock field and zone");
            crate::flink_functions::clock::function(
                field.parse().expect("clock field"),
                zone.into(),
            )
            .call(vec![])
        }
        ExpressionKind::Random => {
            let children = (0..child_counts[node])
                .map(|_| {
                    build_expr(
                        schema,
                        kinds,
                        payload,
                        child_counts,
                        longs,
                        doubles,
                        strings,
                        cursor,
                    )
                })
                .collect();
            crate::flink_functions::random::function(arg & 1 != 0, arg & 2 != 0, arg & 4 != 0)
                .call(children)
        }
        ExpressionKind::FloatingRound => {
            let children = (0..child_counts[node])
                .map(|_| {
                    build_expr(
                        schema,
                        kinds,
                        payload,
                        child_counts,
                        longs,
                        doubles,
                        strings,
                        cursor,
                    )
                })
                .collect();
            crate::flink_functions::floating_round::function(
                (child_counts[node] == 1).then(|| (arg >> 2) as i32 + i32::from(i16::MIN)),
                arg & 1 != 0,
                arg & 2 != 0,
            )
            .call(children)
        }
        ExpressionKind::TextFloat | ExpressionKind::FloatToString => {
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            let function = if kind == ExpressionKind::TextFloat {
                crate::flink_functions::floating_text::parse(arg & 1 != 0, arg & 2 != 0)
            } else {
                crate::flink_functions::floating_text::format(arg as i32)
            };
            function.call(vec![child])
        }
        ExpressionKind::ParsedDecimal => {
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            let decimal = arg & 0xffff;
            crate::flink_functions::decimal_from_text::function(
                (decimal / 100) as u8,
                (decimal % 100) as i8,
                arg & (1 << 16) != 0,
                arg & (1 << 17) != 0,
            )
            .call(vec![child])
        }
        ExpressionKind::StringToInteger | ExpressionKind::IntegerToString => {
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            let function = if kind == ExpressionKind::StringToInteger {
                crate::flink_functions::integer_string::parse_function(
                    cast_data_type(arg & 3),
                    arg & 4 != 0,
                )
            } else {
                crate::flink_functions::integer_string::format_function(
                    payload[node].unsigned_abs() as usize,
                    payload[node] < 0,
                )
            };
            function.call(vec![child])
        }
        ExpressionKind::FromUnixtime => {
            let encoded = strings[arg]
                .as_deref()
                .expect("FROM_UNIXTIME format and offset");
            let (offset, pattern) = encoded.split_once('|').expect("format and offset");
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            let input = datafusion::prelude::Expr::Cast(datafusion::logical_expr::Cast::new(
                Box::new(child),
                DataType::Int64,
            ));
            crate::flink_functions::from_unixtime::from_encoded(offset, pattern)
                .expect("admitted FROM_UNIXTIME pattern")
                .call(vec![input])
        }
        ExpressionKind::BinaryElt => {
            let children = (0..child_counts[node])
                .map(|_| {
                    build_expr(
                        schema,
                        kinds,
                        payload,
                        child_counts,
                        longs,
                        doubles,
                        strings,
                        cursor,
                    )
                })
                .collect::<Vec<_>>();
            crate::flink_functions::binary_elt::function(children.len(), arg as i32).call(children)
        }
        ExpressionKind::BinaryCast => {
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            let length = if payload[node] == 0 {
                usize::MAX
            } else {
                payload[node].unsigned_abs() as usize
            };
            crate::flink_functions::binary_cast::function(length, payload[node] < 0)
                .call(vec![child])
        }
        ExpressionKind::DecimalFloat => {
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            crate::flink_functions::decimal_float::function(arg == 4).call(vec![child])
        }
        ExpressionKind::CollectionCast => {
            let encoded = strings[arg]
                .as_deref()
                .expect("container cast configuration");
            let parts = encoded.splitn(4, '|').collect::<Vec<_>>();
            let target = encoded_field_type(parts[3]);
            crate::flink_functions::collection_cast::function(
                target,
                parts[0] == "1",
                parts[1] == "1",
                parts[2].parse().expect("cast length"),
            )
            .call(vec![build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            )])
        }
        ExpressionKind::DecimalIf => {
            let children = (0..3)
                .map(|_| {
                    build_expr(
                        schema,
                        kinds,
                        payload,
                        child_counts,
                        longs,
                        doubles,
                        strings,
                        cursor,
                    )
                })
                .collect();
            datafusion::logical_expr::ScalarUDF::new_from_impl(
                crate::flink_functions::decimal::DecimalIf::new(
                    (arg / 100) as u8,
                    (arg % 100) as i8,
                ),
            )
            .call(children)
        }
        ExpressionKind::ArrayCast => {
            let target = encoded_field_type(strings[arg].as_deref().expect("ARRAY cast schema"));
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            crate::flink_functions::array_cast::function(target).call(vec![child])
        }
        ExpressionKind::Cast => {
            // `arg` identifies the target; decimal formatting avoids Arrow's per-row Strings.
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            if arg == 6 {
                crate::flink_functions::decimal_string::function().call(vec![child])
            } else {
                datafusion::prelude::Expr::Cast(datafusion::logical_expr::Cast::new(
                    Box::new(child),
                    cast_data_type(arg),
                ))
            }
        }
        // A narrowing cast to an integer target (`arg` is the target int code). Uses the NarrowingCast
        // kernel so the value wraps (integer source) / saturates with NaN→0 (float source) like Flink's
        // primitive Java cast, rather than erroring on overflow as arrow's own cast would.
        ExpressionKind::CastNarrow => {
            let target = cast_data_type(arg);
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            datafusion::logical_expr::ScalarUDF::new_from_impl(NarrowingCast::new(target))
                .call(vec![child])
        }
        ExpressionKind::Call => {
            let op = payload[node];
            let count = child_counts[node] as usize;
            if op == scalar_op::EQUAL && count == 2 {
                let start = *cursor;
                if let Some(column) = trim_length_zero_input(
                    &kinds[start..],
                    &payload[start..],
                    &child_counts[start..],
                    longs,
                ) {
                    let field = schema.field(column);
                    if matches!(field.data_type(), DataType::Binary | DataType::Utf8) {
                        *cursor += 4;
                        let input = datafusion::prelude::Expr::Column(
                            datafusion::common::Column::new_unqualified(field.name()),
                        );
                        return crate::flink_functions::byte_string_text::blank_function(
                            field.data_type().clone(),
                        )
                        .call(vec![input]);
                    }
                }
            }
            let mut args = Vec::with_capacity(count);
            for _ in 0..count {
                args.push(build_expr(
                    schema,
                    kinds,
                    payload,
                    child_counts,
                    longs,
                    doubles,
                    strings,
                    cursor,
                ));
            }
            build_typed_call(schema, op, args)
        }
        ExpressionKind::StringComparison => {
            let left = *cursor;
            let right = left + 1;
            assert_eq!(child_counts[node], 2, "STRING comparison arity");
            *cursor += 2;
            let op = payload[node];
            let lhs = ExpressionKind::from_code(kinds[left]);
            let rhs = ExpressionKind::from_code(kinds[right]);
            let operand = |index: usize| payload[index] as usize;
            if let (Some(ExpressionKind::InputRef), Some(ExpressionKind::LitString))
            | (Some(ExpressionKind::LitString), Some(ExpressionKind::InputRef)) = (lhs, rhs)
            {
                let literal_left = lhs == Some(ExpressionKind::LitString);
                let (input, literal) = if literal_left {
                    (right, left)
                } else {
                    (left, right)
                };
                let mut columns = vec![operand(input)];
                columns.extend(expression_string_cache_position(schema, operand(input)));
                let types = columns
                    .iter()
                    .map(|&i| schema.field(i).data_type().clone())
                    .collect();
                let args = columns
                    .into_iter()
                    .map(|index| {
                        datafusion::prelude::Expr::Column(
                            datafusion::common::Column::new_unqualified(schema.field(index).name()),
                        )
                    })
                    .collect();
                return crate::flink_functions::string_comparison::literal_function(
                    op,
                    types,
                    strings[operand(literal)]
                        .as_deref()
                        .expect("verified non-null STRING literal"),
                    literal_left,
                )
                .call(args);
            }
            assert_eq!(
                (lhs, rhs),
                (
                    Some(ExpressionKind::InputRef),
                    Some(ExpressionKind::InputRef)
                )
            );
            let operands = [operand(left), operand(right)];
            let mut columns = operands.to_vec();
            if let [Some(left), Some(right)] =
                operands.map(|index| expression_string_cache_position(schema, index))
            {
                columns.extend([left, right]);
            }
            let types = columns
                .iter()
                .map(|&index| schema.field(index).data_type().clone())
                .collect();
            let args = columns
                .into_iter()
                .map(|index| {
                    datafusion::prelude::Expr::Column(datafusion::common::Column::new_unqualified(
                        schema.field(index).name(),
                    ))
                })
                .collect();
            crate::flink_functions::string_comparison::function(payload[node], types).call(args)
        }
        ExpressionKind::StringFusion => {
            let count = child_counts[node] as usize;
            let mut children = Vec::with_capacity(count * 2);
            for _ in 0..count {
                children.push(build_expr(
                    schema,
                    kinds,
                    payload,
                    child_counts,
                    longs,
                    doubles,
                    strings,
                    cursor,
                ));
            }
            append_string_caches(schema, &mut children, count);
            crate::flink_functions::string_fusion::literal_comparison(payload[node], count)
                .call(children)
        }
        ExpressionKind::RepresentedStringCaseSelect => {
            let condition = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            let mut arms = (0..2)
                .map(|_| {
                    build_expr(
                        schema,
                        kinds,
                        payload,
                        child_counts,
                        longs,
                        doubles,
                        strings,
                        cursor,
                    )
                })
                .collect();
            append_string_caches(schema, &mut arms, 2);
            crate::flink_functions::jdk_case::represented_case_select(longs.get(arg..))
                .call(std::iter::once(condition).chain(arms).collect())
        }
        ExpressionKind::RepresentedStringCase => {
            let mut children = vec![build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            )];
            append_string_caches(schema, &mut children, 1);
            if child_counts[node] == 2 {
                children.push(build_expr(
                    schema,
                    kinds,
                    payload,
                    child_counts,
                    longs,
                    doubles,
                    strings,
                    cursor,
                ));
            } else {
                children.push(logical_lit(ScalarValue::Boolean(Some(false))));
            }
            crate::flink_functions::jdk_case::represented_case(longs.get(arg..)).call(children)
        }
        ExpressionKind::RepresentedStringEdit | ExpressionKind::SerializedStringEdit => {
            let count = child_counts[node] as usize;
            let mut children = Vec::with_capacity(count * 2);
            for _ in 0..count {
                children.push(build_expr(
                    schema,
                    kinds,
                    payload,
                    child_counts,
                    longs,
                    doubles,
                    strings,
                    cursor,
                ));
            }
            append_string_caches(schema, &mut children, count);
            crate::flink_functions::string_fusion::represented_edit(
                payload[node],
                count,
                kind == ExpressionKind::SerializedStringEdit,
            )
            .call(children)
        }
        ExpressionKind::RepresentedStringLength => {
            let string = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            let bytes = datafusion::functions::core::expr_fn::get_field(string, "utf8");
            build_typed_call(schema, scalar_op::CHAR_LENGTH, vec![bytes])
        }
        ExpressionKind::RepresentedStringComparison => {
            let first = *cursor;
            let is_padding = |index: usize| {
                kinds.get(index).copied() == Some(ExpressionKind::RepresentedStringEdit as i64)
                    && matches!(payload[index], scalar_op::LPAD | scalar_op::RPAD)
                    && child_counts[index] == 3
                    && child_counts
                        .get(index + 1..index + 4)
                        .is_some_and(|children| children.iter().all(|&count| count == 0))
            };
            let input = ExpressionKind::InputRef as i64;
            let comparison = payload[node] & 0xff;
            if matches!(comparison, scalar_op::EQUAL | scalar_op::NOT_EQUAL) {
                let padding = if payload[node] & 0x200 != 0
                    && is_padding(first)
                    && kinds.get(first + 4) == Some(&input)
                {
                    Some((first, first + 4))
                } else if payload[node] & 0x100 != 0
                    && kinds[first] == input
                    && is_padding(first + 1)
                {
                    Some((first + 1, first))
                } else {
                    None
                };
                if let Some((padding, target)) = padding.filter(|&(padding, target)| {
                    kinds[padding + 1] == input && payload[padding + 1] == payload[target]
                }) {
                    *cursor = padding + 1;
                    let mut children = (0..3)
                        .map(|_| {
                            build_expr(
                                schema,
                                kinds,
                                payload,
                                child_counts,
                                longs,
                                doubles,
                                strings,
                                cursor,
                            )
                        })
                        .collect::<Vec<_>>();
                    *cursor = (*cursor).max(target + 1);
                    append_string_caches(schema, &mut children, 3);
                    return crate::flink_functions::string_fusion::padding_source_equality(
                        comparison == scalar_op::NOT_EQUAL,
                    )
                    .call(children);
                }
            }
            let mut children = (0..2)
                .map(|_| {
                    build_expr(
                        schema,
                        kinds,
                        payload,
                        child_counts,
                        longs,
                        doubles,
                        strings,
                        cursor,
                    )
                })
                .collect();
            append_string_caches(schema, &mut children, 2);
            crate::flink_functions::string_fusion::represented_comparison(payload[node])
                .call(children)
        }
        ExpressionKind::StringTrim => {
            let literal =
                ExpressionKind::from_code(kinds[*cursor]) == Some(ExpressionKind::LitString);
            let mut operands: Vec<_> = (0..2)
                .map(|_| {
                    build_expr(
                        schema,
                        kinds,
                        payload,
                        child_counts,
                        longs,
                        doubles,
                        strings,
                        cursor,
                    )
                })
                .collect();
            append_string_caches(schema, &mut operands, 1);
            if child_counts[node] == 3 {
                operands.push(build_expr(
                    schema,
                    kinds,
                    payload,
                    child_counts,
                    longs,
                    doubles,
                    strings,
                    cursor,
                ));
            } else {
                operands.push(logical_lit(ScalarValue::Boolean(Some(false))));
            }
            crate::flink_functions::certified::trim::function(payload[node], literal).call(operands)
        }
        ExpressionKind::ZonedRound => crate::flink_functions::calendar_round::zoned(
            strings[arg]
                .as_deref()
                .expect("calendar rounding zone history"),
        )
        .expect("verified calendar rounding zone history")
        .call(vec![build_expr(
            schema,
            kinds,
            payload,
            child_counts,
            longs,
            doubles,
            strings,
            cursor,
        )]),
        ExpressionKind::ZonedExtract => crate::flink_functions::calendar::zoned(
            strings[arg].as_deref().expect("calendar zone history"),
        )
        .expect("verified calendar zone history")
        .call(vec![build_expr(
            schema,
            kinds,
            payload,
            child_counts,
            longs,
            doubles,
            strings,
            cursor,
        )]),
        ExpressionKind::ZonedDateFormat => {
            let (offsets, pattern) = strings[arg]
                .as_deref()
                .and_then(|encoded| encoded.split_once('|'))
                .expect("zoned DATE_FORMAT pattern and offset history");
            let offsets = crate::flink_functions::calendar::CalendarOffsets::decode(offsets)
                .expect("verified DATE_FORMAT offset history");
            datafusion::logical_expr::ScalarUDF::new_from_impl(DateFormat::new(Some(offsets))).call(
                vec![
                    build_expr(
                        schema,
                        kinds,
                        payload,
                        child_counts,
                        longs,
                        doubles,
                        strings,
                        cursor,
                    ),
                    logical_lit(ScalarValue::Utf8(Some(pattern.to_owned()))),
                ],
            )
        }
        // A JVM UDF node: `arg` indexes the long pool at [udf id, return-type code]; the children are the
        // argument expressions. Builds a JvmUdf scalar function that upcalls the JVM per batch.
        ExpressionKind::Udf
        | ExpressionKind::RustScalarUdf
        | ExpressionKind::RowUdf
        | ExpressionKind::CertifiedRowBuiltin
        | ExpressionKind::DecimalRoundText
        | ExpressionKind::DecimalRuntimeRoundCast
        | ExpressionKind::NumericCast
        | ExpressionKind::CertifiedBuiltin => {
            let id = longs[arg] as i32;
            let row_result = matches!(
                kind,
                ExpressionKind::RowUdf | ExpressionKind::CertifiedRowBuiltin
            );
            let return_type = if row_result {
                encoded_field_type(
                    strings[longs[arg + 1] as usize]
                        .as_deref()
                        .expect("row UDF schema"),
                )
            } else {
                udf_data_type(longs[arg + 1])
            };
            let count = child_counts[node] as usize;
            let first_child = *cursor;
            let mut children = Vec::with_capacity(count);
            for _ in 0..count {
                children.push(build_expr(
                    schema,
                    kinds,
                    payload,
                    child_counts,
                    longs,
                    doubles,
                    strings,
                    cursor,
                ));
            }
            if kind == ExpressionKind::CertifiedBuiltin
                && longs[arg + 2] == certified_op::HIVE_TRIM_EMPTY
                && count == 1
                && ExpressionKind::from_code(kinds[first_child]) == Some(ExpressionKind::InputRef)
                && schema.field(payload[first_child] as usize).data_type() == &DataType::Utf8
            {
                // The worker binding kept the certificate enabled for UTF-8.
                return crate::flink_functions::byte_string_text::blank_function(DataType::Utf8)
                    .call(children);
            }
            if kind == ExpressionKind::CertifiedBuiltin && id == -1 {
                if let Some(function) = crate::flink_functions::verified_arm_math(longs[arg + 2]) {
                    let args = children
                        .into_iter()
                        .map(|child| {
                            use datafusion::prelude::Expr;
                            let Expr::Column(column) = &child else {
                                // Computed operands enter the certificate as DOUBLE.
                                return child;
                            };
                            match schema.field_with_name(&column.name).unwrap().data_type() {
                                DataType::Float64 => child,
                                DataType::Decimal128(_, _) => {
                                    crate::flink_functions::decimal_float::function(false)
                                        .call(vec![child])
                                }
                                _ => Expr::Cast(datafusion::logical_expr::Cast::new(
                                    Box::new(child),
                                    DataType::Float64,
                                )),
                            }
                        })
                        .collect();
                    return function.call(args);
                }
            }
            let mut function = JvmUdf::new(id, return_type, row_result);
            if kind == ExpressionKind::RustScalarUdf {
                let name = strings[longs[arg + 2] as usize]
                    .as_deref()
                    .expect("Rust UDF ID");
                function.rust = crate::udf::ScalarKernel::resolve(name);
            }
            if kind == ExpressionKind::CertifiedBuiltin
                && matches!(
                    longs[arg + 2],
                    certified_op::HALF_POWER
                        | certified_op::HALF_POWER_INTEGER
                        | certified_op::HALF_POWER_DECIMAL
                )
            {
                assert_eq!(count, 1, "certified half-power arity");
                let certificate = longs[arg + 2];
                if id == -1
                    || certificate == certified_op::HALF_POWER
                        && crate::flink_functions::worker_has_verified_half_power()
                {
                    let input = children.pop().unwrap();
                    let input = match certificate {
                        certified_op::HALF_POWER_DECIMAL => {
                            crate::flink_functions::decimal_float::function(false).call(vec![input])
                        }
                        certified_op::HALF_POWER_INTEGER => datafusion::prelude::Expr::Cast(
                            datafusion::logical_expr::Cast::new(Box::new(input), DataType::Float64),
                        ),
                        _ => input,
                    };
                    return build_call(scalar_op::HALF_POWER, vec![input]);
                }
                // Retain Flink's generated Math.pow on workers with a different rounding path.
                return datafusion::logical_expr::ScalarUDF::new_from_impl(function).call(children);
            }
            if matches!(
                kind,
                ExpressionKind::DecimalRoundText | ExpressionKind::DecimalRuntimeRoundCast
            ) {
                function.decimal_runtime_round = Some(longs[arg + 2] != 0);
            }
            function.numeric_cast = kind == ExpressionKind::NumericCast;
            if matches!(
                kind,
                ExpressionKind::CertifiedBuiltin | ExpressionKind::CertifiedRowBuiltin
            ) {
                function.certified_builtin = Some((longs[arg + 2], count));
                let cache_count = match longs[arg + 2] {
                    certified_op::SPLIT_INDEX_INTEGER => 1, // Integer SPLIT_INDEX needs only the source string cache.
                    certified_op::SHA2_RUNTIME => 0, // SHA2 hashes bytes without consulting decoded string caches.
                    certified_op::ROUND_INTEGER
                    | certified_op::TRUNCATE_INTEGER
                    | certified_op::ROUND_FLOATING
                    | certified_op::TRUNCATE_FLOATING_JDK11
                    | certified_op::TRUNCATE_FLOATING_JDK17 => 0,
                    _ => count,
                };
                append_string_caches(schema, &mut children, cache_count);
            }
            datafusion::logical_expr::ScalarUDF::new_from_impl(function).call(children)
        }
        // Preserve the legacy literal encoding used by native timestamp arithmetic. The generated
        // temporal evaluator uses kind 24 for its signed millisecond interval arguments instead.
        ExpressionKind::LitInterval => {
            let millis = longs[arg];
            logical_lit(ScalarValue::IntervalDayTime(Some(
                arrow::datatypes::IntervalDayTime {
                    days: (millis / 86_400_000) as i32,
                    milliseconds: (millis % 86_400_000) as i32,
                },
            )))
        }
        // An exact DECIMAL literal, encoded "unscaled|precision|scale" in the string pool. Built as a
        // Decimal128 scalar so decimal arithmetic (q1's `0.908 * price`) stays exact.
        ExpressionKind::LitDecimal => {
            let encoded = strings[arg].as_deref().expect("decimal literal");
            let mut parts = encoded.split('|');
            let unscaled: i128 = parts
                .next()
                .expect("unscaled")
                .parse()
                .expect("i128 unscaled");
            let precision: u8 = parts
                .next()
                .expect("precision")
                .parse()
                .expect("u8 precision");
            let scale: i8 = parts.next().expect("scale").parse().expect("i8 scale");
            datafusion::prelude::Expr::Literal(
                ScalarValue::Decimal128(Some(unscaled), precision, scale),
                None,
            )
        }
        // Low 16 bits carry result precision*100 + scale; bit 16 retains Flink 1.18's
        // implicit integer casts. Kernels rescale before the final overflow check.
        ExpressionKind::DecimalDivide
        | ExpressionKind::DecimalMod
        | ExpressionKind::DecimalAdd
        | ExpressionKind::DecimalSubtract
        | ExpressionKind::DecimalMultiply => {
            let legacy_integer_cast = arg & (1 << 16) != 0;
            let precision = ((arg & 0xffff) / 100) as u8;
            let scale = ((arg & 0xffff) % 100) as i8;
            let left = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            let right = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            use crate::flink_functions::decimal::{DecimalBinary, DecimalOp};
            use datafusion::logical_expr::ScalarUDF;
            let function = match kind {
                ExpressionKind::DecimalAdd => ScalarUDF::new_from_impl(
                    DecimalBinary::new(DecimalOp::Add, precision, scale)
                        .with_legacy_integer_cast(legacy_integer_cast),
                ),
                ExpressionKind::DecimalSubtract => ScalarUDF::new_from_impl(
                    DecimalBinary::new(DecimalOp::Subtract, precision, scale)
                        .with_legacy_integer_cast(legacy_integer_cast),
                ),
                ExpressionKind::DecimalMultiply => ScalarUDF::new_from_impl(
                    DecimalBinary::new(DecimalOp::Multiply, precision, scale)
                        .with_legacy_integer_cast(legacy_integer_cast),
                ),
                _ => ScalarUDF::new_from_impl(
                    DecimalDivide::new(precision, scale, kind == ExpressionKind::DecimalMod)
                        .with_legacy_integer_cast(legacy_integer_cast),
                ),
            };
            function.call(vec![left, right])
        }
        ExpressionKind::DecimalRound | ExpressionKind::DecimalTruncate => {
            let precision = (arg / 100) as u8;
            let scale = (arg % 100) as i8;
            let mut children = Vec::with_capacity(2);
            for _ in 0..2 {
                children.push(build_expr(
                    schema,
                    kinds,
                    payload,
                    child_counts,
                    longs,
                    doubles,
                    strings,
                    cursor,
                ));
            }
            use crate::flink_functions::decimal::DecimalRound;
            let function = if kind == ExpressionKind::DecimalTruncate {
                DecimalRound::truncate(precision, scale)
            } else {
                DecimalRound::new(precision, scale)
            };
            datafusion::logical_expr::ScalarUDF::new_from_impl(function).call(children)
        }
        // Exact decimal cast: HALF_UP to the declared scale, then NULL on precision overflow.
        ExpressionKind::CastDecimal => {
            let precision = (arg / 100) as u8;
            let scale = (arg % 100) as i8;
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            datafusion::logical_expr::ScalarUDF::new_from_impl(
                crate::flink_functions::decimal::DecimalCast::new(precision, scale),
            )
            .call(vec![child])
        }
        // Field access: extract a named field from a ROW/struct child. `arg` indexes the field name in
        // the string pool; the one child (built next) is the struct-typed expression. get_field returns
        // NULL for a null struct, matching Flink's field access.
        ExpressionKind::FieldAccess => {
            let name = strings[arg].clone().expect("field name");
            let child = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            datafusion::functions::core::expr_fn::get_field(child, name)
        }
        // ITEM — the SQL subscript `array[i]` / `map[key]`, dispatched on the collection child's
        // type. Both paths reproduce Flink's subscript semantics: NULL for a null
        // collection, an out-of-range (1-based) index, or an absent key, and map lookup takes the
        // first match like Flink's linear scan. Runtime subscripts are evaluated as columns.
        ExpressionKind::Item => {
            use datafusion::logical_expr::ExprSchemable;
            let collection = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            let subscript = build_expr(
                schema,
                kinds,
                payload,
                child_counts,
                longs,
                doubles,
                strings,
                cursor,
            );
            let df_schema = DFSchema::try_from(Arc::clone(schema)).expect("calc input schema");
            let collection_type = collection
                .get_type(&df_schema)
                .expect("subscripted collection type");
            match collection_type {
                map_type @ DataType::Map(_, _) | map_type @ DataType::List(_)
                    if matches!(map_type, DataType::Map(_, _)) || arg >= 2 =>
                {
                    if let datafusion::prelude::Expr::Literal(key, _) = &subscript {
                        if !key.is_null() && !matches!(key, ScalarValue::Struct(_)) {
                            return crate::flink_functions::map_lookup::function(
                                map_type,
                                key.clone(),
                            )
                            .call(vec![collection]);
                        }
                    }
                    crate::flink_functions::map_lookup::dynamic_function(
                        map_type,
                        arg == 1 || arg == 3,
                    )
                    .call(vec![collection, subscript])
                }
                array_type @ DataType::List(_) => {
                    crate::flink_functions::array_item::function(array_type)
                        .call(vec![collection, subscript])
                }
                other => panic!("ITEM over unsupported collection type {other}"),
            }
        }
        ExpressionKind::Proctime => {
            crate::flink_functions::clock::function(0, "UTC".into()).call(vec![])
        }
    }
}

// Default TRIM removes only ASCII spaces. Comparing its character length with zero
// can examine the source bytes directly, including Flink's byte-backed strings.
fn trim_length_zero_input(
    kinds: &[i64],
    payload: &[i64],
    child_counts: &[i64],
    longs: &[i64],
) -> Option<usize> {
    let (length, zero) = match child_counts.get(..4)? {
        [1, 1, 0, 0] => (0, 3),
        [0, 1, 1, 0] => (1, 0),
        _ => return None,
    };
    let kind = |index: usize| ExpressionKind::from_code(kinds[index]);
    if kind(length) == Some(ExpressionKind::Call)
        && payload[length] == scalar_op::CHAR_LENGTH
        && kind(length + 1) == Some(ExpressionKind::Call)
        && payload[length + 1] == scalar_op::TRIM_WHITESPACE
        && kind(length + 2) == Some(ExpressionKind::InputRef)
        && matches!(
            kind(zero),
            Some(
                ExpressionKind::LitTiny
                    | ExpressionKind::LitSmall
                    | ExpressionKind::LitInt
                    | ExpressionKind::LitLong
            )
        )
        && longs[payload[zero] as usize] == 0
    {
        return Some(payload[length + 2] as usize);
    }
    None
}

fn append_string_caches(
    schema: &SchemaRef,
    children: &mut Vec<datafusion::prelude::Expr>,
    count: usize,
) {
    for index in 0..count {
        let cache = if let datafusion::logical_expr::Expr::Column(column) = &children[index] {
            schema
                .index_of(&column.name)
                .ok()
                .and_then(|position| expression_string_cache_position(schema, position))
                .map(|i| datafusion::prelude::col(schema.field(i).name()))
        } else {
            None
        };
        children.push(cache.unwrap_or_else(|| logical_lit(ScalarValue::Null)));
    }
}

/// The Arrow type for a cast target code (mirrors the JVM encoder's widening cast targets).
pub(crate) fn cast_data_type(code: usize) -> DataType {
    match CastTarget::from_code(code as i64)
        .unwrap_or_else(|| panic!("unsupported cast target: {code}"))
    {
        CastTarget::Tinyint => DataType::Int8,
        CastTarget::Smallint => DataType::Int16,
        CastTarget::Integer => DataType::Int32,
        CastTarget::Bigint => DataType::Int64,
        CastTarget::Float => DataType::Float32,
        CastTarget::Double => DataType::Float64,
        CastTarget::String => DataType::Utf8,
    }
}

/// Combines decoded operands by op code: arithmetic, the six comparisons, AND/OR/NOT, the null
/// predicates, and searched CASE.
fn build_typed_call(
    schema: &SchemaRef,
    op: i64,
    args: Vec<datafusion::prelude::Expr>,
) -> datafusion::prelude::Expr {
    use datafusion::logical_expr::ExprSchemable;
    if op == scalar_op::BYTE_STRING_CASE {
        return build_call(scalar_op::CASE, args);
    }
    if op == scalar_op::CASE {
        if let Some(fused) = build_case_concat(schema, &args) {
            return fused;
        }
    }
    if op == scalar_op::MULTIPLY {
        if let Some(fused) = build_integer_round_to_multiple(schema, &args) {
            return fused;
        }
    }
    if matches!(
        op,
        scalar_op::ASCII
            | scalar_op::CHAR_LENGTH
            | scalar_op::CONCAT_WS
            | scalar_op::POSITION
            | scalar_op::TO_BASE64
            | scalar_op::TRIM_WHITESPACE
            | scalar_op::LTRIM_WHITESPACE
            | scalar_op::RTRIM_WHITESPACE
    ) {
        let schema = DFSchema::try_from(Arc::clone(schema)).expect("byte-string input schema");
        let types: Vec<_> = args
            .iter()
            .map(|arg| arg.get_type(&schema).expect("operand type"))
            .collect();
        if types.contains(&DataType::Binary) {
            let function = match op {
                scalar_op::ASCII => crate::flink_functions::byte_ascii::function(),
                scalar_op::CHAR_LENGTH => {
                    crate::flink_functions::byte_string_text::length_function()
                }
                scalar_op::CONCAT_WS => crate::flink_functions::byte_concat_ws::function(),
                scalar_op::POSITION => {
                    crate::flink_functions::byte_string_text::position_function(types)
                }
                scalar_op::TO_BASE64 => {
                    crate::flink_functions::function(scalar_op::TO_BASE64_BINARY, args.len())
                        .expect("binary TO_BASE64")
                }
                scalar_op::TRIM_WHITESPACE
                | scalar_op::LTRIM_WHITESPACE
                | scalar_op::RTRIM_WHITESPACE => {
                    crate::flink_functions::byte_string_text::space_trim_function(op)
                }
                _ => unreachable!("matched byte-string function"),
            };
            return function.call(args);
        }
    }
    if op == scalar_op::DIVIDE || (scalar_op::GREATER_THAN..=scalar_op::NOT_EQUAL).contains(&op) {
        let schema = DFSchema::try_from(Arc::clone(schema)).expect("comparison input schema");
        let types: Vec<_> = args
            .iter()
            .map(|arg| arg.get_type(&schema).expect("operand type"))
            .collect();
        let function = if op == scalar_op::DIVIDE {
            crate::flink_functions::integer_divide::function(&types)
        } else {
            crate::flink_functions::numeric::comparison(op, &types)
        };
        if let Some(function) = function {
            return function.call(args);
        }
    }
    build_call(op, args)
}

fn build_integer_round_to_multiple(
    schema: &SchemaRef,
    args: &[datafusion::prelude::Expr],
) -> Option<datafusion::prelude::Expr> {
    use datafusion::logical_expr::ExprSchemable;
    use datafusion::prelude::Expr;

    let [quotient, multiplier @ Expr::Literal(ScalarValue::Int32(Some(multiple)), _)] = args else {
        return None;
    };
    let schema = DFSchema::try_from(Arc::clone(schema)).ok()?;
    let mut quotient = quotient;
    while let Expr::ScalarFunction(function) = quotient {
        let Some(cast) = function.func.inner().downcast_ref::<NarrowingCast>() else {
            break;
        };
        let [input] = function.args.as_slice() else {
            return None;
        };
        if cast.target != DataType::Int32 || input.get_type(&schema).ok()? != DataType::Int32 {
            return None;
        }
        quotient = input;
    }
    let Expr::ScalarFunction(divide) = quotient else {
        return None;
    };
    if *multiple == 0 || divide.name() != "flink_integer_divide" {
        return None;
    }
    let [value, Expr::Literal(ScalarValue::Int32(Some(divisor)), _)] = divide.args.as_slice()
    else {
        return None;
    };
    if divisor != multiple || value.get_type(&schema).ok()? != DataType::Int32 {
        return None;
    }
    Some(
        crate::flink_functions::integer_divide::round_to_multiple_function()
            .call(vec![value.clone(), multiplier.clone()]),
    )
}

fn build_case_concat(
    schema: &SchemaRef,
    args: &[datafusion::prelude::Expr],
) -> Option<datafusion::prelude::Expr> {
    use datafusion::logical_expr::ExprSchemable;
    use datafusion::prelude::Expr;

    let [predicate, plain @ Expr::Column(_), Expr::ScalarFunction(concat)] = args else {
        return None;
    };
    if concat.name() != "flink_concat" || concat.args.is_empty() {
        return None;
    }
    let schema = DFSchema::try_from(Arc::clone(schema)).ok()?;
    // Only direct UTF-8 references and non-null string constants can be read eagerly.
    // Other branches may perform casts, raise errors, or have effects when evaluated.
    if plain.get_type(&schema).ok()? != DataType::Utf8
        || !concat.args.iter().all(|arg| match arg {
            Expr::Column(_) => arg.get_type(&schema).is_ok_and(|t| t == DataType::Utf8),
            Expr::Literal(ScalarValue::Utf8(Some(_)), _) => true,
            _ => false,
        })
    {
        return None;
    }
    let inputs = [predicate.clone(), plain.clone()]
        .into_iter()
        .chain(concat.args.iter().cloned())
        .collect();
    Some(crate::flink_functions::case_concat::function(concat.args.len()).call(inputs))
}

pub(crate) fn build_call(
    op: i64,
    args: Vec<datafusion::prelude::Expr>,
) -> datafusion::prelude::Expr {
    if let Some(function) = crate::flink_functions::function(op, args.len()) {
        return function.call(args);
    }
    match op {
        scalar_op::CONCAT => {
            return datafusion::logical_expr::ScalarUDF::new_from_impl(FlinkConcat::new())
                .call(args);
        }
        scalar_op::CONCAT_WS => {
            let mut args = args;
            // Flink accepts a separator alone; DataFusion requires at least one value to concatenate.
            if args.len() == 1 {
                args.push(logical_lit(ScalarValue::Utf8(None)));
            }
            return datafusion::prelude::Expr::Cast(datafusion::logical_expr::Cast::new(
                Box::new(datafusion::functions::string::concat_ws().call(args)),
                DataType::Utf8,
            ));
        }
        scalar_op::MD5..=scalar_op::SHA512 | scalar_op::SHA1 => {
            let algorithm = match op {
                scalar_op::MD5 => HashAlgorithm::Md5,
                scalar_op::SHA224 => HashAlgorithm::Sha224,
                scalar_op::SHA256 => HashAlgorithm::Sha256,
                scalar_op::SHA384 => HashAlgorithm::Sha384,
                scalar_op::SHA512 => HashAlgorithm::Sha512,
                scalar_op::SHA1 => HashAlgorithm::Sha1,
                _ => unreachable!("matched hash opcode"),
            };
            return datafusion::logical_expr::ScalarUDF::new_from_impl(FlinkHash::new(algorithm))
                .call(args);
        }

        scalar_op::CASE => {
            // Searched CASE: [when1, then1, …, else]. The trailing else is the odd operand out.
            let mut args = args;
            let else_expr = (args.len() % 2 == 1).then(|| Box::new(args.pop().expect("case else")));
            let mut when_then = Vec::with_capacity(args.len() / 2);
            let mut iter = args.into_iter();
            while let (Some(when), Some(then)) = (iter.next(), iter.next()) {
                when_then.push((Box::new(when), Box::new(then)));
            }
            return datafusion::prelude::Expr::Case(datafusion::logical_expr::Case::new(
                None, when_then, else_expr,
            ));
        }
        scalar_op::REPLACE => {
            // REPLACE(s, from, to): replace every occurrence of `from` with `to`.
            let mut a = args.into_iter();
            return datafusion::functions::string::expr_fn::replace(
                a.next().expect("replace string"),
                a.next().expect("replace from"),
                a.next().expect("replace to"),
            );
        }
        scalar_op::ROUND_FLOAT => {
            // ROUND(x) or ROUND(x, scale): opt-in (allowIncompatible) — see the Java encoder.
            return datafusion::functions::math::expr_fn::round(args);
        }
        scalar_op::DATE_FORMAT => {
            // DATE_FORMAT(ts, fmt): fmt is the already-translated chrono pattern (see DateFormat).
            return datafusion::logical_expr::ScalarUDF::new_from_impl(DateFormat::new(None))
                .call(args);
        }
        scalar_op::REGEXP_EXTRACT => {
            // REGEXP_EXTRACT(str, pattern, groupIndex): opt-in (allowIncompatible) — see RegexpExtract.
            return datafusion::logical_expr::ScalarUDF::new_from_impl(RegexpExtract::new())
                .call(args);
        }
        scalar_op::EXTRACT => {
            // EXTRACT(unit FROM ts): unit is a literal chrono field name (see ExtractField).
            return datafusion::logical_expr::ScalarUDF::new_from_impl(ExtractField::new())
                .call(args);
        }
        scalar_op::DATE_FORMAT_LTZ => {
            // DATE_FORMAT(ltz, fmt) with a session zone (opt-in) — see DateFormatLtz. Args: ts, chrono fmt,
            // zone id. Converts the instant to the zone's local wall-clock before formatting.
            return datafusion::logical_expr::ScalarUDF::new_from_impl(DateFormatLtz::new())
                .call(args);
        }
        scalar_op::EXTRACT_LTZ => {
            // EXTRACT(unit FROM ltz) with a session zone (opt-in) — see ExtractFieldLtz. Args: ts, field,
            // zone id. Converts the instant to the zone's local wall-clock before extracting.
            return datafusion::logical_expr::ScalarUDF::new_from_impl(ExtractFieldLtz::new())
                .call(args);
        }
        scalar_op::INTERVAL_SCALE => {
            return datafusion::logical_expr::ScalarUDF::new_from_impl(IntervalScale::new())
                .call(args);
        }
        scalar_op::TIMESTAMP_FROM_MILLIS => {
            return datafusion::logical_expr::create_udf(
                "flink_timestamp_from_millis",
                vec![DataType::Int64],
                streamfusion_bridge::timestamp::timestamp_type(),
                datafusion::logical_expr::Volatility::Immutable,
                Arc::new(datafusion::functions::utils::make_scalar_function(
                    |arrays: &[ArrayRef]| {
                        let millis = arrays[0]
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("timestamp millis");
                        Ok(
                            Arc::new(streamfusion_bridge::timestamp::timestamps_from_millis(
                                millis,
                            )) as ArrayRef,
                        )
                    },
                    vec![],
                )),
            )
            .call(args);
        }
        scalar_op::POSITION => {
            // POSITION(sub IN s) supplies the needle first.
            let mut a = args.into_iter();
            let substring = a.next().expect("position substring");
            let string = a.next().expect("position string");
            return crate::flink_functions::function(scalar_op::STRPOS, 2)
                .expect("position function")
                .call(vec![string, substring]);
        }
        _ => {
            let mut it = args.into_iter();
            let mut next = || it.next().expect("missing operand");
            match op {
                scalar_op::ADD => next() + next(),
                scalar_op::SUBTRACT => next() - next(),
                scalar_op::MULTIPLY => next() * next(),
                scalar_op::DIVIDE => next() / next(),
                scalar_op::MOD => next() % next(),
                scalar_op::NEGATE => datafusion::prelude::Expr::Negative(Box::new(next())),
                scalar_op::GREATER_THAN => next().gt(next()),
                scalar_op::GREATER_OR_EQUAL => next().gt_eq(next()),
                scalar_op::LESS_THAN => next().lt(next()),
                scalar_op::LESS_OR_EQUAL => next().lt_eq(next()),
                scalar_op::EQUAL => next().eq(next()),
                scalar_op::NOT_EQUAL => next().not_eq(next()),
                scalar_op::AND => next().and(next()),
                scalar_op::OR => next().or(next()),
                scalar_op::NOT => !next(),
                scalar_op::IS_NULL => next().is_null(),
                scalar_op::IS_NOT_NULL => next().is_not_null(),
                // x IS [NOT] TRUE/FALSE — three-valued: a null operand is neither true nor false.
                scalar_op::IS_TRUE => next().is_true(),
                scalar_op::IS_NOT_TRUE => next().is_not_true(),
                scalar_op::IS_FALSE => next().is_false(),
                scalar_op::IS_NOT_FALSE => next().is_not_false(),
                scalar_op::CHAR_LENGTH => {
                    datafusion::functions::unicode::expr_fn::character_length(next())
                }
                scalar_op::TRIM_WHITESPACE => {
                    datafusion::functions::string::expr_fn::btrim(vec![next()])
                }
                scalar_op::LTRIM_WHITESPACE => {
                    datafusion::functions::string::expr_fn::ltrim(vec![next()])
                }
                scalar_op::RTRIM_WHITESPACE => {
                    datafusion::functions::string::expr_fn::rtrim(vec![next()])
                }
                scalar_op::ABS_FLOAT => datafusion::functions::math::expr_fn::abs(next()),
                scalar_op::FLOOR_FLOAT => datafusion::functions::math::expr_fn::floor(next()),
                scalar_op::CEIL_FLOAT => datafusion::functions::math::expr_fn::ceil(next()),
                scalar_op::REPEAT => datafusion::functions::string::expr_fn::repeat(next(), next()),
                scalar_op::POWER => datafusion::functions::math::expr_fn::power(next(), next()),
                scalar_op::EXP => datafusion::functions::math::expr_fn::exp(next()),
                scalar_op::LN => datafusion::functions::math::expr_fn::ln(next()),
                scalar_op::SIN => datafusion::functions::math::expr_fn::sin(next()),
                scalar_op::COS => datafusion::functions::math::expr_fn::cos(next()),
                scalar_op::TAN => datafusion::functions::math::expr_fn::tan(next()),
                scalar_op::ASIN => datafusion::functions::math::expr_fn::asin(next()),
                scalar_op::ACOS => datafusion::functions::math::expr_fn::acos(next()),
                scalar_op::ATAN => datafusion::functions::math::expr_fn::atan(next()),
                scalar_op::LOG10 => datafusion::functions::math::expr_fn::log10(next()),
                scalar_op::LIKE => {
                    datafusion::prelude::Expr::Like(datafusion::logical_expr::Like::new(
                        false,
                        Box::new(next()),
                        Box::new(next()),
                        None,
                        false,
                    ))
                }
                other => panic!("unsupported expression op: {other}"),
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct FlinkConcat {
    signature: datafusion::logical_expr::Signature,
}

impl FlinkConcat {
    fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for FlinkConcat {
    fn name(&self) -> &str {
        "flink_concat"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, inputs: &[DataType]) -> datafusion::common::Result<DataType> {
        if inputs.is_empty()
            || inputs
                .iter()
                .any(|t| !matches!(t, DataType::Utf8 | DataType::Binary | DataType::Null))
        {
            return datafusion::common::exec_err!("CONCAT expects character arguments");
        }
        Ok(if inputs.contains(&DataType::Binary) {
            DataType::Binary
        } else {
            DataType::Utf8
        })
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use arrow::buffer::NullBuffer;
        use datafusion::logical_expr::ColumnarValue;

        if args.return_field.data_type() == &DataType::Binary {
            return crate::flink_functions::byte_concat::concat(&args.args, args.number_rows);
        }

        // Children are already evaluated. Inspect their validity once, before copying any bytes.
        let mut nulls = None;
        for arg in &args.args {
            match arg {
                ColumnarValue::Scalar(value) if value.is_null() => {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
                }
                ColumnarValue::Array(array) => {
                    nulls = NullBuffer::union(nulls.as_ref(), array.nulls());
                }
                _ => {}
            }
        }
        match nulls {
            Some(nulls) if nulls.null_count() > 0 => concat_valid_rows(&args.args, nulls),
            // No mask is needed; return DataFusion's validated buffers without rebuilding them.
            _ => datafusion::functions::string::concat().invoke_with_args(args),
        }
    }
}

fn concat_valid_rows(
    args: &[datafusion::logical_expr::ColumnarValue],
    nulls: arrow::buffer::NullBuffer,
) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
    use arrow::buffer::OffsetBuffer;
    use datafusion::common::{cast::as_string_array, exec_datafusion_err, exec_err};
    use datafusion::logical_expr::ColumnarValue;

    enum Input<'a> {
        Scalar(&'a str),
        Array(&'a StringArray),
    }

    if nulls.null_count() == nulls.len() {
        return Ok(ColumnarValue::Array(Arc::new(StringArray::new_null(
            nulls.len(),
        ))));
    }
    let inputs = args
        .iter()
        .map(|arg| match arg {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(s))) => Ok(Input::Scalar(s)),
            ColumnarValue::Array(array) => {
                let array = as_string_array(array)?;
                if array.len() != nulls.len() {
                    return exec_err!("CONCAT arguments have different lengths");
                }
                Ok(Input::Array(array))
            }
            _ => exec_err!("CONCAT expects UTF-8 strings"),
        })
        .collect::<datafusion::common::Result<Vec<_>>>()?;
    let mut offsets = Vec::with_capacity(nulls.len() + 1);
    let mut values = Vec::new();
    offsets.push(0i32);
    for row in 0..nulls.len() {
        if nulls.is_valid(row) {
            for input in &inputs {
                let value = match input {
                    Input::Scalar(s) => s,
                    Input::Array(array) => array.value(row),
                };
                values.extend_from_slice(value.as_bytes());
            }
        }
        offsets.push(
            i32::try_from(values.len()).map_err(|_| {
                exec_datafusion_err!("CONCAT output exceeds the UTF-8 offset limit")
            })?,
        );
    }
    // SAFETY: whole UTF-8 strings are appended only for valid rows. Offsets start at zero,
    // stay within the checked i32 range and end at values.len(); the mask has one bit per row.
    let result = unsafe {
        StringArray::new_unchecked(
            OffsetBuffer::new(offsets.into()),
            values.into(),
            Some(nulls),
        )
    };
    Ok(ColumnarValue::Array(Arc::new(result)))
}

#[derive(Debug, PartialEq, Eq, Hash)]
enum HashAlgorithm {
    Md5,
    Sha1,
    Sha224,
    Sha256,
    Sha384,
    Sha512,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct FlinkHash {
    algorithm: HashAlgorithm,
    signature: datafusion::logical_expr::Signature,
}

impl FlinkHash {
    fn new(algorithm: HashAlgorithm) -> Self {
        Self {
            algorithm,
            signature: datafusion::logical_expr::Signature::any(
                1,
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for FlinkHash {
    fn name(&self) -> &str {
        match self.algorithm {
            HashAlgorithm::Md5 => "flink_md5",
            HashAlgorithm::Sha1 => "flink_sha1",
            HashAlgorithm::Sha224 => "flink_sha224",
            HashAlgorithm::Sha256 => "flink_sha256",
            HashAlgorithm::Sha384 => "flink_sha384",
            HashAlgorithm::Sha512 => "flink_sha512",
        }
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        if !matches!(
            arg_types,
            [DataType::Utf8 | DataType::Binary | DataType::Null]
        ) {
            return datafusion::common::plan_err!("{} expects one character argument", self.name());
        }
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return datafusion::common::exec_err!("{} expects exactly one argument", self.name());
        };
        match self.algorithm {
            HashAlgorithm::Md5 => hash_string::<md5::Md5>(input),
            HashAlgorithm::Sha1 => hash_string::<sha1::Sha1>(input),
            HashAlgorithm::Sha224 => hash_string::<sha2::Sha224>(input),
            HashAlgorithm::Sha256 => hash_string::<sha2::Sha256>(input),
            HashAlgorithm::Sha384 => hash_string::<sha2::Sha384>(input),
            HashAlgorithm::Sha512 => hash_string::<sha2::Sha512>(input),
        }
    }
}

fn hash_string<D: sha2::Digest>(
    input: &datafusion::logical_expr::ColumnarValue,
) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
    use arrow::array::BinaryArray;
    use arrow::buffer::OffsetBuffer;
    use datafusion::common::{cast::as_binary_array, exec_datafusion_err, exec_err};
    use datafusion::logical_expr::ColumnarValue;

    let width = <D as sha2::Digest>::output_size() * 2;
    match input {
        ColumnarValue::Scalar(
            ScalarValue::Utf8(None) | ScalarValue::Binary(None) | ScalarValue::Null,
        ) => Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None))),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(value))) => {
            let mut hex = Vec::with_capacity(width);
            append_digest_hex::<D>(value, &mut hex);
            let hex = String::from_utf8(hex).map_err(|e| exec_datafusion_err!("{e}"))?;
            Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(hex))))
        }
        ColumnarValue::Scalar(ScalarValue::Binary(Some(value))) => {
            let mut hex = Vec::with_capacity(width);
            append_digest_hex::<D>(value, &mut hex);
            let hex = String::from_utf8(hex).map_err(|e| exec_datafusion_err!("{e}"))?;
            Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(hex))))
        }
        ColumnarValue::Array(array) if array.data_type() == &DataType::Null => Ok(
            ColumnarValue::Array(arrow::array::new_null_array(&DataType::Utf8, array.len())),
        ),
        ColumnarValue::Array(array) => {
            let binary;
            let strings = if let Some(strings) = array.as_any().downcast_ref::<StringArray>() {
                binary = BinaryArray::new(
                    strings.offsets().clone(),
                    strings.values().clone(),
                    strings.nulls().cloned(),
                );
                &binary
            } else {
                as_binary_array(array)?
            };
            let capacity = (strings.len() - strings.null_count())
                .checked_mul(width)
                .filter(|size| *size <= i32::MAX as usize)
                .ok_or_else(|| {
                    exec_datafusion_err!("Hash output exceeds the UTF-8 offset limit")
                })?;
            let mut offsets = Vec::with_capacity(strings.len() + 1);
            let mut values = Vec::with_capacity(capacity);
            offsets.push(0i32);
            for value in strings.iter() {
                if let Some(value) = value {
                    append_digest_hex::<D>(value, &mut values);
                }
                offsets.push(values.len() as i32);
            }
            // SAFETY: hex is ASCII; each non-NULL row writes exactly `width` bytes. The checked
            // total fits i32, offsets delimit those bytes, and the input mask has the same length.
            let result = unsafe {
                StringArray::new_unchecked(
                    OffsetBuffer::new(offsets.into()),
                    values.into(),
                    strings.nulls().cloned(),
                )
            };
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
        _ => exec_err!("Hash input must be a character string"),
    }
}

pub(crate) fn append_digest_hex<D: sha2::Digest>(value: impl AsRef<[u8]>, output: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in D::digest(value.as_ref()) {
        output.push(HEX[(byte >> 4) as usize]);
        output.push(HEX[(byte & 0xf) as usize]);
    }
}

/// A narrowing numeric cast to an integer type with Flink's primitive-Java-cast semantics: an integer
/// source truncates to the low bits (two's-complement wraparound), a float/double source rounds toward
/// zero and saturates to int/long with NaN→0, then truncates the low bits for byte/short. Rust's
/// staged `as` casts reproduce this where Arrow's own cast would error on overflow. The JVM
/// encoder (KIND_CAST_NARROW) emits it only for a narrowing int→int or a float/double→int cast; see
/// divergences/07.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct NarrowingCast {
    target: DataType,
    signature: datafusion::logical_expr::Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct IntervalScale {
    signature: datafusion::logical_expr::Signature,
}

impl IntervalScale {
    fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for IntervalScale {
    fn name(&self) -> &str {
        "interval_scale"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        // Flink carries day-time intervals as signed millisecond longs. Returning that boundary
        // representation also lets the result flow directly into ArrowToRowDataOperator.
        Ok(DataType::Int64)
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::logical_expr::ColumnarValue;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let factors = arrow::compute::cast(&arrays[1], &DataType::Int64)?;
        let factors = factors
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("interval multiplier");
        let millis: Int64Array = match arrays[0].data_type() {
            DataType::Int64 => arrays[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("millisecond interval")
                .clone(),
            DataType::Interval(arrow::datatypes::IntervalUnit::DayTime) => arrays[0]
                .as_any()
                .downcast_ref::<IntervalDayTimeArray>()
                .expect("day-time interval")
                .iter()
                .map(|interval| {
                    interval.map(|value| value.days as i64 * 86_400_000 + value.milliseconds as i64)
                })
                .collect(),
            other => {
                return datafusion::common::exec_err!(
                    "interval_scale expected a day-time interval, got {other}"
                )
            }
        };
        let values: Int64Array = millis
            .iter()
            .zip(factors.iter())
            .map(|(interval, factor)| match (interval, factor) {
                (Some(interval), Some(factor)) => Some(interval * factor),
                _ => None,
            })
            .collect();
        Ok(ColumnarValue::Array(Arc::new(values)))
    }
}

impl NarrowingCast {
    pub(crate) fn new(target: DataType) -> Self {
        Self {
            target,
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for NarrowingCast {
    fn name(&self) -> &str {
        "narrowing_cast"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(self.target.clone())
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::logical_expr::ColumnarValue;
        if let [ColumnarValue::Array(input)] = args.args.as_slice() {
            if matches!(
                self.target,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ) && input.data_type() == &self.target
            {
                return Ok(ColumnarValue::Array(input.clone()));
            }
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let input = &arrays[0];
        let result: ArrayRef = match input.data_type() {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                use arrow::datatypes::{Int16Type, Int32Type, Int64Type, Int8Type};
                // Primitive narrowing is total: map values once and retain the immutable validity.
                macro_rules! cast_integer {
                    ($array:ty) => {{
                        let values = input.as_any().downcast_ref::<$array>().unwrap();
                        match &self.target {
                            DataType::Int8 => {
                                Arc::new(values.unary::<_, Int8Type>(|v| v as i8)) as ArrayRef
                            }
                            DataType::Int16 => {
                                Arc::new(values.unary::<_, Int16Type>(|v| v as i16)) as ArrayRef
                            }
                            DataType::Int32 => {
                                Arc::new(values.unary::<_, Int32Type>(|v| v as i32)) as ArrayRef
                            }
                            _ => Arc::new(values.unary::<_, Int64Type>(|v| v as i64)) as ArrayRef,
                        }
                    }};
                }
                match input.data_type() {
                    DataType::Int8 => cast_integer!(Int8Array),
                    DataType::Int16 => cast_integer!(Int16Array),
                    DataType::Int32 => cast_integer!(Int32Array),
                    DataType::Int64 => cast_integer!(Int64Array),
                    _ => unreachable!(),
                }
            }
            DataType::Decimal128(_, scale) if (0..=38).contains(scale) => {
                let divisor = 10_i128.pow(*scale as u32);
                let values = datafusion::common::cast::as_decimal128_array(input)?;
                match &self.target {
                    DataType::Int8 => Arc::new(
                        values
                            .iter()
                            .map(|v| v.map(|v| (v / divisor) as i8))
                            .collect::<Int8Array>(),
                    ),
                    DataType::Int16 => Arc::new(
                        values
                            .iter()
                            .map(|v| v.map(|v| (v / divisor) as i16))
                            .collect::<Int16Array>(),
                    ),
                    DataType::Int32 => Arc::new(
                        values
                            .iter()
                            .map(|v| v.map(|v| (v / divisor) as i32))
                            .collect::<Int32Array>(),
                    ),
                    _ => Arc::new(
                        values
                            .iter()
                            .map(|v| v.map(|v| (v / divisor) as i64))
                            .collect::<Int64Array>(),
                    ),
                }
            }
            // Java float→byte/short first saturates to int, then narrows by discarding high bits.
            DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                let widened = arrow::compute::cast(input, &DataType::Float64)?;
                let vals = widened
                    .as_any()
                    .downcast_ref::<arrow::array::Float64Array>()
                    .expect("f64 narrowing source");
                match &self.target {
                    DataType::Int8 => Arc::new(
                        vals.iter()
                            .map(|o| o.map(|v| v as i32 as i8))
                            .collect::<Int8Array>(),
                    ),
                    DataType::Int16 => Arc::new(
                        vals.iter()
                            .map(|o| o.map(|v| v as i32 as i16))
                            .collect::<Int16Array>(),
                    ),
                    DataType::Int32 => Arc::new(
                        vals.iter()
                            .map(|o| o.map(|v| v as i32))
                            .collect::<Int32Array>(),
                    ),
                    _ => Arc::new(
                        vals.iter()
                            .map(|o| o.map(|v| v as i64))
                            .collect::<Int64Array>(),
                    ),
                }
            }
            other => {
                return Err(datafusion::error::DataFusionError::Internal(format!(
                    "narrowing_cast: unsupported source type {other:?}"
                )))
            }
        };
        Ok(ColumnarValue::Array(result))
    }
}

#[cfg(test)]
mod narrowing_identity_tests {
    use super::*;
    use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};

    fn invoke(input: ColumnarValue, target: DataType) -> ColumnarValue {
        let source = input.data_type();
        let rows = match &input {
            ColumnarValue::Array(array) => array.len(),
            ColumnarValue::Scalar(_) => 1,
        };
        NarrowingCast::new(target.clone())
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![input],
                arg_fields: vec![Arc::new(arrow::datatypes::Field::new("v", source, true))],
                number_rows: rows,
                return_field: Arc::new(arrow::datatypes::Field::new("v", target, true)),
                config_options: Arc::new(Default::default()),
            })
            .unwrap()
    }

    #[test]
    fn same_width_arrays_retain_slices_validity_and_owned_buffers() {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(arrow::array::Int8Array::from(vec![
                Some(42),
                Some(i8::MIN),
                None,
            ])),
            Arc::new(arrow::array::Int16Array::from(vec![
                Some(42),
                Some(i16::MIN),
                None,
            ])),
            Arc::new(arrow::array::Int32Array::from(vec![
                Some(42),
                Some(i32::MIN),
                None,
            ])),
            Arc::new(arrow::array::Int64Array::from(vec![
                Some(42),
                Some(i64::MIN),
                None,
            ])),
        ];
        for array in arrays {
            for len in [0, 2] {
                let input = array.slice(1, len);
                let ColumnarValue::Array(output) = invoke(
                    ColumnarValue::Array(input.clone()),
                    input.data_type().clone(),
                ) else {
                    panic!("expected array")
                };
                assert!(Arc::ptr_eq(&input, &output));
                assert_eq!(output.len(), len);
                output.to_data().validate_full().unwrap();
            }
        }
    }

    #[test]
    fn scalar_materialization_and_real_narrowing_keep_their_existing_contract() {
        for input in [ScalarValue::Int32(Some(i32::MIN)), ScalarValue::Int32(None)] {
            let ColumnarValue::Array(output) =
                invoke(ColumnarValue::Scalar(input.clone()), DataType::Int32)
            else {
                panic!("expected existing scalar materialization")
            };
            assert_eq!(output.len(), 1);
            assert_eq!(ScalarValue::try_from_array(&output, 0).unwrap(), input);
        }
        let input: ArrayRef = Arc::new(Int64Array::from(vec![Some(i64::MAX), None, Some(128)]));
        let ColumnarValue::Array(output) = invoke(ColumnarValue::Array(input), DataType::Int8)
        else {
            panic!("expected narrowed array")
        };
        assert_eq!(
            output
                .as_any()
                .downcast_ref::<arrow::array::Int8Array>()
                .unwrap(),
            &arrow::array::Int8Array::from(vec![Some(-1), None, Some(-128)])
        );
    }

    #[test]
    fn primitive_narrowing_preserves_sliced_validity_and_wraps_each_destination_width() {
        let short: ArrayRef = Arc::new(Int16Array::from(vec![
            Some(i16::MIN),
            Some(i16::MAX),
            None,
            Some(129),
            Some(-129),
        ]));
        let int: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(i32::MIN),
            Some(i32::MAX),
            None,
            Some(129),
            Some(-129),
        ]));
        let long: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(i64::MIN),
            Some(i64::MAX),
            None,
            Some(129),
            Some(-129),
        ]));
        for (input, target) in [
            (short, DataType::Int8),
            (int.clone(), DataType::Int8),
            (int, DataType::Int16),
            (long.clone(), DataType::Int8),
            (long.clone(), DataType::Int16),
            (long, DataType::Int32),
        ] {
            let expected: ArrayRef = match target {
                DataType::Int8 => Arc::new(Int8Array::from(vec![
                    Some(0),
                    Some(-1),
                    None,
                    Some(-127),
                    Some(127),
                ])),
                DataType::Int16 => Arc::new(Int16Array::from(vec![
                    Some(0),
                    Some(-1),
                    None,
                    Some(129),
                    Some(-129),
                ])),
                _ => Arc::new(Int32Array::from(vec![
                    Some(0),
                    Some(-1),
                    None,
                    Some(129),
                    Some(-129),
                ])),
            };
            let original = input.to_data();
            for offset in 0..=input.len() {
                let input = input.slice(offset, input.len() - offset);
                let ColumnarValue::Array(output) =
                    invoke(ColumnarValue::Array(input.clone()), target.clone())
                else {
                    panic!("expected integer array")
                };
                assert_eq!(
                    output.to_data(),
                    expected.slice(offset, input.len()).to_data()
                );
                assert_eq!(output.nulls(), input.nulls());
                if let (Some(output), Some(input)) = (output.nulls(), input.nulls()) {
                    assert_eq!(
                        output.inner().values().as_ptr(),
                        input.inner().values().as_ptr()
                    );
                }
                drop(input);
                output.to_data().validate_full().unwrap();
            }
            assert_eq!(input.to_data(), original);
        }
    }
}

/// Byte-exact decimal `/` and `%` with Flink's semantics, which arrow's decimal division cannot
/// reproduce (it derives a different quotient scale). Flink's runtime
/// (`DecimalDataUtils.divide`/`mod`) computes `BigDecimal.divide(divisor, MathContext(38, HALF_UP))`
/// — the exact quotient rounded to 38 *significant digits* — then `fromBigDecimal(bd, p, s)` rescales
/// to the declared `DECIMAL(p, s)` with HALF_UP and reports NULL when the result exceeds `p` digits.
/// Both steps are reproduced here on big integers (the intermediate can exceed 38 digits, hence
/// num-bigint). Modulo follows `BigDecimal.remainder` with the same MathContext: the integral
/// quotient must be representable with 38 significant digits. A zero divisor fails the evaluation, as Flink's ArithmeticException fails
/// the job; a NULL operand yields NULL. Operands are Decimal128 columns or integers (scale 0).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct DecimalDivide {
    precision: u8,
    scale: i8,
    modulo: bool,
    legacy_integer_cast: bool,
    signature: datafusion::logical_expr::Signature,
}

impl DecimalDivide {
    fn new(precision: u8, scale: i8, modulo: bool) -> Self {
        Self {
            precision,
            scale,
            modulo,
            legacy_integer_cast: false,
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }

    fn with_legacy_integer_cast(mut self, enabled: bool) -> Self {
        self.legacy_integer_cast = enabled;
        self
    }
}

/// (unscaled, scale) view of a decimal-or-integer array cell, or None when null.
pub(crate) fn decimal_cell(array: &ArrayRef, row: usize) -> Option<(i128, i8)> {
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        DataType::Decimal128(_, s) => {
            let a = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("decimal128");
            Some((a.value(row), *s))
        }
        DataType::Int64 => Some((
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .value(row) as i128,
            0,
        )),
        DataType::Int32 => Some((
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("int32")
                .value(row) as i128,
            0,
        )),
        DataType::Int16 => Some((
            array
                .as_any()
                .downcast_ref::<arrow::array::Int16Array>()
                .expect("int16")
                .value(row) as i128,
            0,
        )),
        DataType::Int8 => Some((
            array
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("int8")
                .value(row) as i128,
            0,
        )),
        other => panic!("decimal divide over unsupported operand type {other:?}"),
    }
}

/// The exact quotient of two (unscaled, scale) decimals, rounded to 38 significant digits with
/// HALF_UP — the value `BigDecimal.divide(divisor, MathContext(38, HALF_UP))` produces — returned as
/// an (unscaled, scale) big pair. The divisor must be non-zero.
pub(crate) fn quotient_38_digits(a: i128, s1: i8, b: i128, s2: i8) -> (num_bigint::BigInt, i64) {
    use num_bigint::{BigInt, Sign};
    // v1 / v2 = (a·10^s2) / (b·10^s1).
    let n = BigInt::from(a) * BigInt::from(10u8).pow(s2.max(0) as u32);
    let d = BigInt::from(b) * BigInt::from(10u8).pow(s1.max(0) as u32);
    let negative =
        (n.sign() == Sign::Minus) != (d.sign() == Sign::Minus) && n.sign() != Sign::NoSign;
    let (n, d) = (n.magnitude().clone(), d.magnitude().clone());
    if n == num_bigint::BigUint::from(0u8) {
        return (BigInt::from(0), 0);
    }
    // Scale the numerator so the integer quotient carries exactly 38 significant digits, then round
    // once with HALF_UP off the exact remainder. digits(n·10^g / d) is monotone in g, so start from
    // the digit-count estimate and step until it lands on 38.
    let mut g: i64 = 38 - (n.to_string().len() as i64 - d.to_string().len() as i64) - 1;
    loop {
        // For a negative g, scale the denominator instead of truncating the numerator, so the
        // division (and its remainder, which drives the rounding) stays exact.
        let (num, den) = if g >= 0 {
            (
                &n * num_bigint::BigUint::from(10u8).pow(g as u32),
                d.clone(),
            )
        } else {
            (
                n.clone(),
                &d * num_bigint::BigUint::from(10u8).pow((-g) as u32),
            )
        };
        let q = &num / &den;
        let digits = q.to_string().len() as i64;
        if digits < 38 {
            g += 38 - digits.max(1);
            continue;
        }
        if digits > 38 {
            g -= digits - 38;
            continue;
        }
        let r = &num % &den;
        let rounded = if &r * 2u8 >= den { q + 1u8 } else { q };
        let signed = BigInt::from_biguint(if negative { Sign::Minus } else { Sign::Plus }, rounded);
        return (signed, g);
    }
}

// Long division in at most 18-digit chunks keeps remainder * factor inside u128 for
// a 64-bit divisor. It retains the full 38-digit intermediate, including double rounding.
fn compact_quotient_38(a: i128, s1: i8, b: i128, s2: i8) -> Option<(i128, i16)> {
    let (numerator, divisor) = (a.unsigned_abs(), b.unsigned_abs());
    if divisor == 0
        || divisor > u64::MAX as u128
        || numerator >= 10_u128.pow(38)
        || s1 < 0
        || s2 < 0
    {
        return None;
    }
    if numerator == 0 {
        return Some((0, 0));
    }
    let mut exponent = numerator.ilog10() as i16 - divisor.ilog10() as i16;
    let below = if exponent >= 0 {
        numerator < divisor * 10_u128.pow(exponent as u32)
    } else {
        numerator * 10_u128.pow((-exponent) as u32) < divisor
    };
    if below {
        exponent -= 1;
    }
    let digits = 37 - exponent;
    let (mut quotient, mut remainder) = (numerator / divisor, numerator % divisor);
    let mut remaining = digits;
    while remaining > 0 {
        let step = remaining.min(18);
        let factor = 10_u128.pow(step as u32);
        let scaled = remainder * factor;
        quotient = quotient * factor + scaled / divisor;
        remainder = scaled % divisor;
        remaining -= step;
    }
    if remainder * 2 >= divisor {
        quotient += 1;
    }
    let signed = if (a < 0) != (b < 0) {
        -(quotient as i128)
    } else {
        quotient as i128
    };
    Some((signed, digits + s1 as i16 - s2 as i16))
}

fn rescale_compact_quotient(value: i128, scale: i16, precision: u8, target: i8) -> Option<i128> {
    let difference = target as i16 - scale;
    let result = if difference >= 0 {
        value.checked_mul(10_i128.checked_pow(difference as u32)?)?
    } else if let Some(divisor) = 10_i128.checked_pow((-difference) as u32) {
        value / divisor
            + if (value % divisor).abs() >= divisor / 2 {
                value.signum()
            } else {
                0
            }
    } else {
        0
    };
    (result.abs() < 10_i128.pow(precision as u32)).then_some(result)
}

#[cfg(test)]
mod decimal_string_cast_tests {
    use super::*;
    use arrow::array::{Decimal128Array, StringArray};

    fn projection() -> CalcExpression {
        CalcExpression {
            kinds: vec![11, 0],
            payload: vec![6, 0],
            child_counts: vec![1, 0],
            longs: vec![],
            doubles: vec![],
            strings: vec![],
            projection_roots: vec![0],
            condition_root: -1,
            output_names: vec!["v".into()],
            compiled: None,
        }
    }

    #[test]
    fn decimal_cast_preserves_plain_notation_scale_nulls_and_slices() {
        for (precision, scale, expected) in [
            (4, 3, "0.001".to_owned()),
            (18, 18, format!("0.{}1", "0".repeat(17))),
            (38, 38, format!("0.{}1", "0".repeat(37))),
            (38, 0, "1".to_owned()),
        ] {
            let values = Decimal128Array::from(vec![Some(7), Some(1), Some(-1), Some(0), None])
                .with_precision_and_scale(precision, scale)
                .unwrap();
            let batch = RecordBatch::try_from_iter(vec![("d", Arc::new(values) as ArrayRef)])
                .unwrap()
                .slice(1, 4);
            let zero = if scale == 0 {
                "0".to_owned()
            } else {
                format!("0.{}", "0".repeat(scale as usize))
            };
            let negative = format!("-{expected}");
            let mut cast = projection();
            assert_eq!(
                cast.evaluate(batch.clone()).column(0).as_ref(),
                &StringArray::from(vec![
                    Some(expected.as_str()),
                    Some(&negative),
                    Some(&zero),
                    None
                ])
            );
            assert_eq!(cast.evaluate(batch.slice(0, 0)).num_rows(), 0);
        }
    }

    #[test]
    fn decimal_cast_does_not_round_large_integer_coefficients() {
        let max = 10_i128.pow(38) - 1;
        let values = Decimal128Array::from(vec![max, -max, 9_007_199_254_740_993])
            .with_precision_and_scale(38, 0)
            .unwrap();
        let batch = RecordBatch::try_from_iter(vec![("d", Arc::new(values) as ArrayRef)]).unwrap();
        let expected = StringArray::from(vec![
            max.to_string(),
            (-max).to_string(),
            "9007199254740993".into(),
        ]);
        assert_eq!(projection().evaluate(batch).column(0).as_ref(), &expected);
    }

    #[test]
    fn decimal_literal_formatting_broadcasts_without_rounding() {
        let input = Decimal128Array::from(vec![1, 2, 3])
            .with_precision_and_scale(4, 3)
            .unwrap();
        let batch = RecordBatch::try_from_iter(vec![("d", Arc::new(input) as ArrayRef)]).unwrap();
        let mut cast = projection();
        cast.kinds[1] = 16;
        cast.strings = vec![Some("-1|38|38".into())];
        let expected = format!("-0.{}1", "0".repeat(37));
        assert_eq!(
            cast.evaluate(batch).column(0).as_ref(),
            &StringArray::from(vec![expected; 3])
        );
    }
}

#[cfg(test)]
mod compact_decimal_tests {
    use super::*;

    #[test]
    fn compact_division_retains_two_half_up_rounds() {
        let divisor = 999_999_999_999_999_999;
        let whole = 100_000_000_000_000_000_000;
        let numerator = whole * divisor + divisor / 2;
        for sign in [-1, 1] {
            let (value, scale) = compact_quotient_38(sign * numerator, 0, divisor, 0).unwrap();
            assert_eq!(
                rescale_compact_quotient(value, scale, 38, 0),
                Some(sign * (whole + 1))
            );
        }
    }

    #[test]
    fn compact_division_matches_big_integer_context_and_rescale() {
        let values = [
            0,
            1,
            2,
            9,
            10,
            99,
            i64::MAX as i128,
            10_i128.pow(37),
            10_i128.pow(38) - 1,
        ];
        let divisors = [1, 2, 3, 7, 10, 99, i64::MAX as i128, u64::MAX as i128];
        for a in values {
            for b in divisors {
                for sign in [-1, 1] {
                    for (s1, s2) in [(0, 0), (2, 0), (0, 38), (38, 0), (38, 38)] {
                        let (value, scale) = compact_quotient_38(sign * a, s1, b, s2).unwrap();
                        let (exact, exact_scale) = quotient_38_digits(sign * a, s1, b, s2);
                        for (p, s) in [(38, 0), (38, 6), (38, 38), (7, 2)] {
                            assert_eq!(
                                rescale_compact_quotient(value, scale, p, s),
                                rescale_half_up(exact.clone(), exact_scale, p, s),
                                "a={a} b={b} sign={sign} scales=({s1},{s2}) result=({p},{s})"
                            );
                        }
                    }
                }
            }
        }
        assert!(compact_quotient_38(1, 0, 10_i128.pow(37), 0).is_none());
        assert!(compact_quotient_38(i128::MIN, 0, 1, 0).is_none());
    }
}

/// `BigDecimal.remainder(..., MathContext(38))` for a non-zero divisor. The remainder is exact,
/// but the integral quotient must fit the context after removing any trailing zeroes.
pub(crate) fn remainder_38_digits(
    a: i128,
    s1: i8,
    b: i128,
    s2: i8,
) -> datafusion::common::Result<(num_bigint::BigInt, i64)> {
    use num_bigint::BigInt;
    use num_traits::ToPrimitive;
    let n = BigInt::from(a) * BigInt::from(10u8).pow(s2.max(0) as u32);
    let d = BigInt::from(b) * BigInt::from(10u8).pow(s1.max(0) as u32);
    let q = &n / &d; // BigInt division truncates toward zero, like divideToIntegralValue
    if q.magnitude()
        .to_u128()
        .is_none_or(|value| value >= 10_u128.pow(38))
        && q.magnitude().to_str_radix(10).trim_end_matches('0').len() > 38
    {
        return Err(datafusion::error::DataFusionError::External(Box::new(
            streamfusion_bridge::FlinkException::arithmetic("Division impossible".into()),
        )));
    }
    let sm = s1.max(s2) as i64;
    let r = BigInt::from(a) * BigInt::from(10u8).pow((sm - s1 as i64) as u32)
        - q * BigInt::from(b) * BigInt::from(10u8).pow((sm - s2 as i64) as u32);
    Ok((r, sm))
}

impl datafusion::logical_expr::ScalarUDFImpl for DecimalDivide {
    fn name(&self) -> &str {
        if self.modulo {
            "flink_decimal_mod"
        } else {
            "flink_decimal_divide"
        }
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Decimal128(self.precision, self.scale))
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::logical_expr::ColumnarValue;
        use num_bigint::BigInt;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let (left, right) = (&arrays[0], &arrays[1]);
        use crate::flink_functions::decimal::{check_legacy_integer_cast, legacy_integer_limit};
        let limits = [left, right].map(|input| {
            legacy_integer_limit(
                self.legacy_integer_cast,
                input.data_type(),
                self.precision,
                self.scale,
            )
        });
        let mut out = Vec::with_capacity(left.len());
        for row in 0..left.len() {
            let (Some((a, s1)), Some((b, s2))) =
                (decimal_cell(left, row), decimal_cell(right, row))
            else {
                out.push(None);
                continue;
            };
            check_legacy_integer_cast(a, limits[0])?;
            check_legacy_integer_cast(b, limits[1])?;
            if b == 0 {
                let message = if a == 0 {
                    "Division undefined"
                } else {
                    "Division by zero"
                };
                return Err(datafusion::error::DataFusionError::External(Box::new(
                    streamfusion_bridge::FlinkException::arithmetic(message.into()),
                )));
            }
            if !self.modulo {
                if let Some((value, scale)) = compact_quotient_38(a, s1, b, s2) {
                    out.push(rescale_compact_quotient(
                        value,
                        scale,
                        self.precision,
                        self.scale,
                    ));
                    continue;
                }
            }
            let (unscaled, scale) = if self.modulo {
                remainder_38_digits(a, s1, b, s2)?
            } else {
                quotient_38_digits(a, s1, b, s2)
            };
            out.push(rescale_half_up(unscaled, scale, self.precision, self.scale));
        }
        let result = Decimal128Array::from(out)
            .with_precision_and_scale(self.precision, self.scale)
            .map_err(|e| datafusion::error::DataFusionError::ArrowError(Box::new(e), None))?;
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

/// One strftime parse per distinct pattern instead of one per row: chrono's `format(...)` re-parses
/// the pattern inside every `Display`, and profiling showed that parse plus the per-row `String` it
/// was rendered into dominating `DATE_FORMAT`'s cost. The encoder passes a validated literal
/// pattern, so in practice this parses once per batch; formatting then writes into the caller's
/// reused buffer. A pattern chrono cannot parse fails the query loudly (the old path panicked
/// inside `Display` instead) — unreachable, since the JVM encoder admits only translated literals.
///
/// Patterns made only of literals and zero-padded date/time fields — every Nexmark pattern, and
/// nearly every real one — are additionally lowered to a digit-writing plan: chrono's rendering
/// goes through its `Display` machinery (per-item `core::fmt` dispatch and padding), which a q17
/// profile still showed as the bulk of `DATE_FORMAT` after the parse was hoisted. The lowered
/// plan writes ASCII digits straight into the reused buffer; output is byte-identical (same
/// zero-padded decimals), and a year outside 4 digits falls back to chrono for that row.
pub(crate) struct CompiledFormat {
    pattern: String,
    items: Vec<chrono::format::Item<'static>>,
    fast: Option<Vec<FastSeg>>,
}

enum FastSeg {
    Literal(String),
    Year4,
    Month2,
    Day2,
    Hour2,
    Minute2,
    Second2,
}

fn lower_fast(items: &[chrono::format::Item<'static>]) -> Option<Vec<FastSeg>> {
    use chrono::format::{Item, Numeric, Pad};
    items
        .iter()
        .map(|item| match item {
            Item::Literal(s) => Some(FastSeg::Literal((*s).to_string())),
            Item::OwnedLiteral(s) => Some(FastSeg::Literal(s.to_string())),
            Item::Space(s) => Some(FastSeg::Literal((*s).to_string())),
            Item::OwnedSpace(s) => Some(FastSeg::Literal(s.to_string())),
            Item::Numeric(numeric, Pad::Zero) => match numeric {
                Numeric::Year => Some(FastSeg::Year4),
                Numeric::Month => Some(FastSeg::Month2),
                Numeric::Day => Some(FastSeg::Day2),
                Numeric::Hour => Some(FastSeg::Hour2),
                Numeric::Minute => Some(FastSeg::Minute2),
                Numeric::Second => Some(FastSeg::Second2),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

fn push2(buf: &mut String, value: u32) {
    debug_assert!(value < 100);
    buf.push((b'0' + (value / 10) as u8) as char);
    buf.push((b'0' + (value % 10) as u8) as char);
}

impl CompiledFormat {
    pub(crate) fn new() -> Self {
        Self {
            pattern: String::new(),
            items: Vec::new(),
            fast: None,
        }
    }

    pub(crate) fn format_into(
        &mut self,
        buf: &mut String,
        wall: chrono::NaiveDateTime,
        pattern: &str,
    ) -> datafusion::common::Result<()> {
        use std::fmt::Write as _;
        if self.pattern != pattern || self.items.is_empty() {
            self.items = chrono::format::StrftimeItems::new(pattern)
                .parse_to_owned()
                .map_err(|e| {
                    datafusion::common::DataFusionError::Execution(format!(
                        "invalid DATE_FORMAT pattern {pattern}: {e}"
                    ))
                })?;
            self.pattern = pattern.to_string();
            self.fast = lower_fast(&self.items);
        }
        buf.clear();
        if let Some(segs) = &self.fast {
            if Self::render_fast(buf, segs, wall) {
                return Ok(());
            }
            buf.clear();
        }
        write!(buf, "{}", wall.format_with_items(self.items.iter())).map_err(|_| {
            datafusion::common::DataFusionError::Execution(format!(
                "DATE_FORMAT failed to render pattern {pattern}"
            ))
        })
    }

    fn render_fast(buf: &mut String, segs: &[FastSeg], wall: chrono::NaiveDateTime) -> bool {
        use chrono::{Datelike, Timelike};
        if wall.nanosecond() >= 1_000_000_000 {
            return false; // chrono renders a leap second as :60 — let it
        }
        for seg in segs {
            match seg {
                FastSeg::Literal(s) => buf.push_str(s),
                FastSeg::Year4 => {
                    let year = wall.year();
                    if !(0..=9999).contains(&year) {
                        return false; // chrono prints these unpadded/signed — let it
                    }
                    push2(buf, year as u32 / 100);
                    push2(buf, year as u32 % 100);
                }
                FastSeg::Month2 => push2(buf, wall.month()),
                FastSeg::Day2 => push2(buf, wall.day()),
                FastSeg::Hour2 => push2(buf, wall.hour()),
                FastSeg::Minute2 => push2(buf, wall.minute()),
                FastSeg::Second2 => push2(buf, wall.second()),
            }
        }
        true
    }
}

/// Flink's `DATE_FORMAT(timestamp, format)`: format the timestamp's UTC wall-clock with the given
/// pattern — `LocalDateTime.ofInstant(ts, UTC).format(DateTimeFormatter.ofPattern(format))`. The JVM
/// encoder passes a restricted numeric pattern using strftime tokens. Formatting uses Java's
/// proleptic Gregorian calendar and year-of-era over the full millisecond range, independently of
/// chrono's smaller supported date range. TIMESTAMP values already represent the UTC wall-clock.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct DateFormat {
    signature: datafusion::logical_expr::Signature,
    offsets: Option<crate::flink_functions::calendar::CalendarOffsets>,
}

impl DateFormat {
    fn new(offsets: Option<crate::flink_functions::calendar::CalendarOffsets>) -> Self {
        Self {
            offsets,
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for DateFormat {
    fn name(&self) -> &str {
        "date_format"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::logical_expr::ColumnarValue;
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let times = streamfusion_bridge::timestamp::TimestampColumn::try_new(arrays[0].as_ref())?;
        let formats = arrow::compute::cast(&arrays[1], &DataType::Utf8)?;
        let formats = formats
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8 format");
        let mut builder = arrow::array::StringBuilder::new();
        let mut compiled = crate::flink_functions::date_format::TimestampFormat::default();
        let mut buf = String::new();
        for row in 0..rows {
            if times.is_null(row) || formats.is_null(row) {
                builder.append_null();
                continue;
            }
            let timestamp = times.value(row)?;
            let offset = self
                .offsets
                .as_ref()
                .map_or(0, |zone| zone.offset(timestamp.millis()));
            compiled.format_into(&mut buf, timestamp, offset, formats.value(row))?;
            builder.append_value(&buf);
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Flink's `EXTRACT(unit FROM ts)` (the lowering of `YEAR`/`MONTH`/`HOUR`/…): extract an integer field
/// from the timestamp's UTC wall-clock. The timestamp column is naive (no zone), so its stored millis are
/// the wall-clock at UTC and `from_timestamp_millis(...).naive_utc()` recovers exactly the fields Flink
/// reads. The JVM encoder admits this only over a plain `TIMESTAMP` and only for the fields whose value
/// is identical in Flink and chrono (year/month/day 1-based, hour/minute/second) — see `emitExtract`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ExtractField {
    signature: datafusion::logical_expr::Signature,
}

impl ExtractField {
    fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for ExtractField {
    fn name(&self) -> &str {
        "extract_field"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use chrono::{Datelike, Timelike};
        use datafusion::logical_expr::ColumnarValue;
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let times = crate::flink_functions::map_timestamp_millis(&arrays[0], |millis| millis)?;
        let units = arrow::compute::cast(&arrays[1], &DataType::Utf8)?;
        let units = units
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8 unit");
        let mut builder = Int64Array::builder(rows);
        for row in 0..rows {
            if times.is_null(row) || units.is_null(row) {
                builder.append_null();
                continue;
            }
            match chrono::DateTime::from_timestamp_millis(times.value(row)) {
                Some(instant) => {
                    let dt = instant.naive_utc();
                    let value = match units.value(row) {
                        "year" => dt.year() as i64,
                        "month" => dt.month() as i64,
                        "day" => dt.day() as i64,
                        "hour" => dt.hour() as i64,
                        "minute" => dt.minute() as i64,
                        "second" => dt.second() as i64,
                        other => panic!("unsupported EXTRACT unit: {other}"),
                    };
                    builder.append_value(value);
                }
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Converts an epoch-millis instant to its wall-clock `NaiveDateTime` in the given session time zone —
/// the shift Flink applies to a `TIMESTAMP_LTZ` before formatting/extracting. The zone is either a fixed
/// offset (`+HH:MM`) or an IANA name (incl. `UTC`); the JVM encoder (`nativeZoneSupported`) gates the
/// accepted forms, so an unparseable zone (returning None → NULL) should not occur. This uses chrono-tz's
/// bundled IANA database, which can differ from the JVM's tzdb at edges (version skew, DST beyond ~2100,
/// deep history) — the reason this whole path is opt-in behind allowIncompatible.
pub(crate) fn instant_local(millis: i64, zone: &str) -> Option<chrono::NaiveDateTime> {
    let instant = chrono::DateTime::from_timestamp_millis(millis)?;
    if zone.starts_with('+') || zone.starts_with('-') {
        let (hh, mm) = zone[1..].split_once(':')?;
        let secs = hh.parse::<i32>().ok()? * 3600 + mm.parse::<i32>().ok()? * 60;
        let offset = if zone.starts_with('-') {
            chrono::FixedOffset::west_opt(secs)?
        } else {
            chrono::FixedOffset::east_opt(secs)?
        };
        Some(instant.with_timezone(&offset).naive_local())
    } else {
        let tz: chrono_tz::Tz = zone.parse().ok()?;
        Some(instant.with_timezone(&tz).naive_local())
    }
}

/// `DATE_FORMAT` over a `TIMESTAMP_LTZ` (opt-in, allowIncompatible): like `DateFormat`, but converts the
/// instant to the session zone's local wall-clock (`instant_local`) before formatting, matching Flink's
/// `formatTimestamp(ts, pattern, zone)`. Args: the timestamp, the chrono pattern, the zone id. The
/// byte-parity default routes this through Flink's own code via the JVM upcall instead (see `NativeUdf`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct DateFormatLtz {
    signature: datafusion::logical_expr::Signature,
}

impl DateFormatLtz {
    fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for DateFormatLtz {
    fn name(&self) -> &str {
        "date_format_ltz"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::logical_expr::ColumnarValue;
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let times = crate::flink_functions::map_timestamp_millis(&arrays[0], |millis| millis)?;
        let formats = arrow::compute::cast(&arrays[1], &DataType::Utf8)?;
        let formats = formats
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8 format");
        let zones = arrow::compute::cast(&arrays[2], &DataType::Utf8)?;
        let zones = zones
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8 zone");
        let mut builder = arrow::array::StringBuilder::new();
        let mut compiled = CompiledFormat::new();
        let mut buf = String::new();
        for row in 0..rows {
            if times.is_null(row) || formats.is_null(row) || zones.is_null(row) {
                builder.append_null();
                continue;
            }
            match instant_local(times.value(row), zones.value(row)) {
                Some(local) => {
                    compiled.format_into(&mut buf, local, formats.value(row))?;
                    builder.append_value(&buf);
                }
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// `EXTRACT(unit FROM ltz)` over a `TIMESTAMP_LTZ` (opt-in, allowIncompatible): like `ExtractField`, but
/// extracts from the session zone's local wall-clock (`instant_local`), matching Flink's
/// `extractFromTimestamp(unit, ts, zone)`. Args: the timestamp, the chrono field name, the zone id.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ExtractFieldLtz {
    signature: datafusion::logical_expr::Signature,
}

impl ExtractFieldLtz {
    fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for ExtractFieldLtz {
    fn name(&self) -> &str {
        "extract_field_ltz"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use chrono::{Datelike, Timelike};
        use datafusion::logical_expr::ColumnarValue;
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let times = crate::flink_functions::map_timestamp_millis(&arrays[0], |millis| millis)?;
        let units = arrow::compute::cast(&arrays[1], &DataType::Utf8)?;
        let units = units
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8 unit");
        let zones = arrow::compute::cast(&arrays[2], &DataType::Utf8)?;
        let zones = zones
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8 zone");
        let mut builder = Int64Array::builder(rows);
        for row in 0..rows {
            if times.is_null(row) || units.is_null(row) || zones.is_null(row) {
                builder.append_null();
                continue;
            }
            match instant_local(times.value(row), zones.value(row)) {
                Some(dt) => {
                    let value = match units.value(row) {
                        "year" => dt.year() as i64,
                        "month" => dt.month() as i64,
                        "day" => dt.day() as i64,
                        "hour" => dt.hour() as i64,
                        "minute" => dt.minute() as i64,
                        "second" => dt.second() as i64,
                        other => panic!("unsupported EXTRACT unit: {other}"),
                    };
                    builder.append_value(value);
                }
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Flink's `REGEXP_EXTRACT(str, regex, extractIndex)`: compile `regex`, find the first match in `str`,
/// and return the `extractIndex`-th capture group (0 = the whole match), or NULL when there is no match,
/// the group did not participate, the index is out of range, the pattern fails to compile, or any
/// argument is NULL — a faithful port of `SqlFunctionUtils.regexpExtract`, which wraps the whole thing in
/// a try/catch returning null. Opt-in only (allowIncompatible): Java's `java.util.regex` and Rust's
/// `regex` engine agree on the common syntax but diverge on advanced features (backreferences,
/// lookaround, some class/Unicode edges), which the JVM encoder cannot statically rule out — so the
/// encoder admits this only under the flag, matching Comet's stance on regex. The encoder further
/// requires a literal pattern, so every row's pattern is identical and the regex compiles once per batch.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct RegexpExtract {
    signature: datafusion::logical_expr::Signature,
}

impl RegexpExtract {
    fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for RegexpExtract {
    fn name(&self) -> &str {
        "regexp_extract"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::logical_expr::ColumnarValue;
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let strs = arrow::compute::cast(&arrays[0], &DataType::Utf8)?;
        let pats = arrow::compute::cast(&arrays[1], &DataType::Utf8)?;
        let idxs = arrow::compute::cast(&arrays[2], &DataType::Int64)?;
        let strs = strs
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8 str");
        let pats = pats
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8 pattern");
        let idxs = idxs
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64 index");
        // The pattern is a literal (encoder-enforced), so compile it once and reuse. An invalid pattern
        // compiles to None, which — like Flink's catch — yields NULL for every row.
        let compiled: Option<regex::Regex> = (rows > 0 && !pats.is_null(0))
            .then(|| regex::Regex::new(pats.value(0)).ok())
            .flatten();
        let mut builder = arrow::array::StringBuilder::new();
        for row in 0..rows {
            if strs.is_null(row) || pats.is_null(row) || idxs.is_null(row) {
                builder.append_null();
                continue;
            }
            let index = idxs.value(row);
            let group = match compiled.as_ref() {
                Some(re) if index >= 0 => re
                    .captures(strs.value(row))
                    .and_then(|caps| caps.get(index as usize))
                    .map(|m| m.as_str()),
                _ => None,
            };
            match group {
                Some(piece) => builder.append_value(piece),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Arrow type of a UDF argument/result value-type code (mirrors NativeUdf's TYPE_* constants; a code
/// ≥ 1000 is a DECIMAL(p, s) packed as 1000 + p*100 + s).
pub(crate) fn udf_data_type(code: i64) -> DataType {
    match code {
        0 => DataType::Utf8,
        1 => DataType::Int64,
        2 => DataType::Int32,
        3 => DataType::Float64,
        4 => DataType::Boolean,
        5 => DataType::Float32,
        6 => DataType::Int16,
        7 => DataType::Int8,
        9 => DataType::Date32,
        10 => DataType::Time32(TimeUnit::Millisecond),
        11 => streamfusion_bridge::timestamp::timestamp_type(),
        12 => DataType::Int32,
        13 => DataType::Int64,
        14 => DataType::Binary,
        code if code >= 1000 => {
            DataType::Decimal128(((code - 1000) / 100) as u8, ((code - 1000) % 100) as i8)
        }
        other => panic!("unsupported UDF type code: {other}"),
    }
}

/// A user-defined Flink `ScalarFunction` the native engine cannot implement itself, evaluated by
/// upcalling the JVM once per batch (see `NativeUdf` on the Java side) — the StreamFusion analog of
/// datafusion-comet's `JvmScalarUdfExpr`. It builds a batch of the argument columns, exports it over the
/// Arrow C Data Interface, calls `NativeUdf.invokeUdf` (which runs the actual `eval` over the whole batch
/// and exports the result column), then imports that column. One JNI crossing per batch — columnar, no
/// per-row boundary. Because it runs the same JVM `eval`, the result is byte-identical to Flink.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct JvmUdf {
    id: i32,
    return_type: DataType,
    signature: datafusion::logical_expr::Signature,
    row_result: bool,
    decimal_runtime_round: Option<bool>,
    numeric_cast: bool,
    certified_builtin: Option<(i64, usize)>,
    rust: Option<&'static crate::udf::ScalarKernel>,
}

impl JvmUdf {
    fn new(id: i32, return_type: DataType, row_result: bool) -> Self {
        Self {
            id,
            return_type,
            row_result,
            decimal_runtime_round: None,
            numeric_cast: false,
            certified_builtin: None,
            rust: None,
            signature: datafusion::logical_expr::Signature::variadic_any(if row_result {
                datafusion::logical_expr::Volatility::Volatile
            } else {
                datafusion::logical_expr::Volatility::Immutable
            }),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for JvmUdf {
    fn name(&self) -> &str {
        "jvm_udf"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(self.return_type.clone())
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::common::DataFusionError;
        use datafusion::logical_expr::ColumnarValue;
        let exec = |e: String| DataFusionError::Execution(e);
        if let Some(kernel) = self.rust {
            if let Some(result) = kernel.evaluate(&args, &self.return_type)? {
                return Ok(result);
            }
        }
        if let Some((12, count)) = self.certified_builtin {
            if let [ColumnarValue::Array(source), ColumnarValue::Array(bits)] = &args.args[..count]
            {
                if let Some(output) = crate::flink_functions::sha2_runtime::evaluate([source, bits])
                {
                    return Ok(ColumnarValue::Array(output));
                }
            }
        }
        if let Some((11, count)) = self.certified_builtin {
            if let [ColumnarValue::Array(source), ColumnarValue::Array(delimiter), ColumnarValue::Array(index)] =
                &args.args[..count]
            {
                let caches = match &args.args[count] {
                    ColumnarValue::Array(cache) => std::slice::from_ref(cache),
                    _ => &[],
                };
                if let Some(output) = crate::flink_functions::split_index::integer_separator(
                    [source, delimiter, index],
                    caches,
                ) {
                    return Ok(ColumnarValue::Array(output));
                }
            }
        }
        if let Some((operation @ certified_op::LPAD_EQUAL..=certified_op::OVERLAY_REPLACE, count)) =
            self.certified_builtin
        {
            if let Some(output) = crate::flink_functions::string_fusion::evaluate(
                operation,
                &args.args[..count],
                &args.args[count..],
                args.number_rows,
            ) {
                return Ok(ColumnarValue::Array(output));
            }
        }
        let mut arrays = if self.row_result {
            args.args
                .into_iter()
                .map(|value| value.into_array(args.number_rows))
                .collect::<datafusion::common::Result<Vec<_>>>()?
        } else {
            ColumnarValue::values_to_arrays(&args.args)?
        };
        let mut string_caches = Vec::new();
        if let Some((operation, count)) = self.certified_builtin {
            use crate::flink_functions::{runtime_json_path, RuntimeJsonProjection};
            let runtime_json = match operation {
                certified_op::JSON_VALUE_RUNTIME_PATH => Some(RuntimeJsonProjection::Value),
                certified_op::JSON_VALUE_RUNTIME_PATH_LEGACY => {
                    Some(RuntimeJsonProjection::LegacyValue)
                }
                certified_op::JSON_QUERY_RUNTIME_PATH => Some(RuntimeJsonProjection::Query),
                _ => None,
            };
            if let Some(projection) = runtime_json {
                if let Some(output) =
                    runtime_json_path(&arrays[..count], &arrays[count..], projection)
                {
                    return Ok(ColumnarValue::Array(output));
                }
            }
            if matches!(
                operation,
                certified_op::JSON_RAW_ARRAY_ABSENT
                    | certified_op::JSON_RAW_ARRAY_NULL
                    | certified_op::JSON_RAW_OBJECT_ABSENT
                    | certified_op::JSON_RAW_OBJECT_NULL
            ) {
                if let Some(output) = crate::flink_functions::json_raw_constructor::evaluate(
                    &arrays[..count],
                    &arrays[count..],
                    matches!(
                        operation,
                        certified_op::JSON_RAW_OBJECT_ABSENT | certified_op::JSON_RAW_OBJECT_NULL
                    ),
                    matches!(
                        operation,
                        certified_op::JSON_RAW_ARRAY_ABSENT | certified_op::JSON_RAW_OBJECT_ABSENT
                    ),
                ) {
                    return Ok(ColumnarValue::Array(output));
                }
            }
            if matches!(
                operation,
                certified_op::ROUND_FLOATING
                    | certified_op::TRUNCATE_FLOATING_JDK11
                    | certified_op::TRUNCATE_FLOATING_JDK17
            ) {
                if let Some(output) = crate::flink_functions::floating_round::certified(
                    &arrays[..count],
                    operation != certified_op::ROUND_FLOATING,
                    operation == certified_op::TRUNCATE_FLOATING_JDK17,
                ) {
                    return output.map(ColumnarValue::Array);
                }
            }
            if (certified_op::REGEXP..=certified_op::RTRIM).contains(&operation)
                || (certified_op::ENCODE_CHARSET..=certified_op::DECODE_CHARSET_LEGACY_BOM)
                    .contains(&operation)
                || matches!(
                    operation,
                    certified_op::ROUND_INTEGER | certified_op::TRUNCATE_INTEGER
                )
                || (certified_op::REGEXP_ARRAY_CARDINALITY
                    ..=certified_op::FROM_UNIXTIME_RUNTIME_NUMERIC)
                    .contains(&(operation & 0xffff))
            {
                if let Some(output) = crate::flink_functions::certified::evaluate(
                    operation,
                    &arrays[..count],
                    &arrays[count..],
                    &self.return_type,
                ) {
                    return Ok(ColumnarValue::Array(output));
                }
            }
            for (index, cache) in arrays[count..].iter().enumerate() {
                if cache.data_type() != &DataType::Null {
                    string_caches.push((index, cache.clone()));
                }
            }
            arrays.truncate(count);
        }
        if let Some(truncate) = self.decimal_runtime_round {
            use crate::flink_functions::decimal_round_text;
            let output = match self.return_type {
                DataType::Decimal128(precision, scale) => {
                    decimal_round_text::normalize(&arrays, truncate, precision, scale)
                }
                DataType::Utf8 => decimal_round_text::evaluate(&arrays, truncate),
                _ => decimal_round_text::cast_integral(&arrays, truncate, &self.return_type),
            };
            if let Some(output) = output {
                return Ok(ColumnarValue::Array(output));
            }
        }
        if self.numeric_cast {
            if let Some(output) =
                crate::flink_functions::numeric_cast::evaluate(&arrays, &self.return_type)
            {
                return Ok(ColumnarValue::Array(output));
            }
        }
        // Pack the argument columns into one batch (arg0..argN-1) to hand across the boundary at once.
        let mut fields: Vec<Field> = arrays
            .iter()
            .enumerate()
            .map(|(i, a)| {
                Field::new(format!("arg{i}"), a.data_type().clone(), true).with_metadata(
                    args.arg_fields
                        .get(i)
                        .map(|field| field.metadata().clone())
                        .unwrap_or_default(),
                )
            })
            .collect();
        for (index, cache) in string_caches {
            fields.push(streamfusion_bridge::string_cache::string_cache_field(
                index,
                cache.data_type().clone(),
            ));
            arrays.push(cache);
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|e| exec(e.to_string()))?;
        let rows = batch.num_rows();
        let struct_data = StructArray::from(batch).to_data();

        // Export the args; the JVM imports and releases them within the call. Allocate empty output
        // structs the JVM fills; Rust then takes ownership of the result via from_ffi.
        let mut in_array = FFI_ArrowArray::new(&struct_data);
        let mut in_schema =
            FFI_ArrowSchema::try_from(struct_data.data_type()).map_err(|e| exec(e.to_string()))?;
        let mut out_array = FFI_ArrowArray::empty();
        let mut out_schema = FFI_ArrowSchema::empty();

        let vm = JVM
            .get()
            .ok_or_else(|| exec("JVM not captured for UDF upcall".to_string()))?;
        let mut env = vm
            .attach_current_thread()
            .map_err(|e| exec(e.to_string()))?;
        if let Err(error) = env.call_static_method(
            "tech/streamfusion/operator/NativeUdf",
            "invokeUdf",
            "(IJJJJ)V",
            &[
                jni::objects::JValue::Int(self.id),
                jni::objects::JValue::Long(&mut in_array as *mut FFI_ArrowArray as jlong),
                jni::objects::JValue::Long(&mut in_schema as *mut FFI_ArrowSchema as jlong),
                jni::objects::JValue::Long(&mut out_array as *mut FFI_ArrowArray as jlong),
                jni::objects::JValue::Long(&mut out_schema as *mut FFI_ArrowSchema as jlong),
            ],
        ) {
            if env.exception_check().unwrap_or(false) {
                let throwable = env.exception_occurred().expect("capture scalar exception");
                // Arrow release callbacks call Java while arguments unwind. Keep the original
                // throwable alive without leaving it pending during those calls, as in Comet.
                env.exception_clear()
                    .expect("clear scalar exception before Arrow release");
                let throwable = env
                    .new_global_ref(throwable)
                    .expect("retain scalar exception");
                std::panic::resume_unwind(Box::new(JavaException(throwable)));
            }
            return Err(exec(format!("UDF upcall failed: {error}")));
        }

        // The JVM exports the result as a one-field root, i.e. a struct{result}; take that one column.
        let data = unsafe { import_array_data(out_array, &out_schema) }
            .map_err(|e| exec(e.to_string()))?;
        let result = StructArray::from(data);
        if self.row_result
            && (result.len() != rows || result.column(0).data_type() != &self.return_type)
        {
            return Err(exec(
                "row UDF returned an unexpected row count or type".into(),
            ));
        }
        Ok(ColumnarValue::Array(result.column(0).clone()))
    }
}

/// The compile-time view of a schema. RexInputRef is positional, while DataFusion's logical Column
/// is name-based. Flink plans can legitimately carry duplicate names (nested ranks commonly have
/// two hidden `w0$o0` fields), so compiling against the Arrow names can silently bind an input ref
/// to the first duplicate. Give every field a stable positional name; the resulting physical Column
/// keeps its resolved index and evaluates against the original batch by position.
fn indexed_schema(schema: &SchemaRef) -> SchemaRef {
    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let mut metadata = field.metadata().clone();
                if is_string_cache_field(field) {
                    if let Some(input) = string_cache_index(field.name()) {
                        metadata.insert(STRING_CACHE_INPUT.into(), input.to_string());
                    }
                }
                Field::new(
                    format!("__streamfusion_input_{index}"),
                    field.data_type().clone(),
                    field.is_nullable(),
                )
                .with_metadata(metadata)
            })
            .collect::<Vec<_>>(),
    ))
}

/// Compiles an expression tree against a schema, coerced like the planner's logical pipeline so the
/// physical expression sees the operand types the host would. A coercion or planning failure comes
/// back as an error rather than a panic, so a plan-time caller can decline the tree.
pub(crate) fn try_compile_expr(
    schema: &SchemaRef,
    kinds: &[i64],
    payload: &[i64],
    child_counts: &[i64],
    longs: &[i64],
    doubles: &[f64],
    strings: &[Option<String>],
    root: usize,
) -> Result<Arc<dyn PhysicalExpr>, DataFusionError> {
    let indexed_schema = indexed_schema(schema);
    let indexed_df_schema = DFSchema::try_from(indexed_schema.as_ref().clone())?;
    let mut cursor = root;
    let logical = build_expr(
        &indexed_schema,
        kinds,
        payload,
        child_counts,
        longs,
        doubles,
        strings,
        &mut cursor,
    );
    let context = SimplifyContext::builder()
        .with_schema(Arc::new(indexed_df_schema.clone()))
        .build();
    let coerced = ExprSimplifier::new(context).coerce(logical, &indexed_df_schema)?;
    create_physical_expr(&coerced, &indexed_df_schema, &ExecutionProps::new())
}

/// A compiled expression tree against a schema; see [`try_compile_expr`].
pub(crate) fn compile_expr(
    schema: &SchemaRef,
    _df_schema: &DFSchema,
    kinds: &[i64],
    payload: &[i64],
    child_counts: &[i64],
    longs: &[i64],
    doubles: &[f64],
    strings: &[Option<String>],
    root: usize,
) -> Arc<dyn PhysicalExpr> {
    try_compile_expr(
        schema,
        kinds,
        payload,
        child_counts,
        longs,
        doubles,
        strings,
        root,
    )
    .expect("failed to compile expr")
}

/// The Arrow type an expression tree evaluates to over `schema`, without evaluating it.
pub(crate) fn infer_expr_type(
    schema: &SchemaRef,
    kinds: &[i64],
    payload: &[i64],
    child_counts: &[i64],
    longs: &[i64],
    doubles: &[f64],
    strings: &[Option<String>],
    root: usize,
) -> Result<DataType, DataFusionError> {
    try_compile_expr(
        schema,
        kinds,
        payload,
        child_counts,
        longs,
        doubles,
        strings,
        root,
    )?
    .data_type(&indexed_schema(schema))
}

#[cfg(test)]
mod integer_rounding_tests {
    use super::*;
    use arrow::array::{Int32Array, Int64Array};

    fn rounding(
        schema: &SchemaRef,
        cast_target: i64,
        casts: usize,
        divisor: i64,
        multiple: i64,
    ) -> Arc<dyn PhysicalExpr> {
        let mut nodes = vec![
            (ExpressionKind::CastNarrow, CastTarget::Integer as i64, 1),
            (ExpressionKind::Call, scalar_op::MULTIPLY, 2),
        ];
        nodes.extend(std::iter::repeat_n(
            (ExpressionKind::CastNarrow, cast_target, 1),
            casts,
        ));
        nodes.extend([
            (ExpressionKind::Call, scalar_op::DIVIDE, 2),
            (ExpressionKind::InputRef, 0, 0),
            (ExpressionKind::LitInt, 0, 0),
            (ExpressionKind::LitInt, 1, 0),
        ]);
        let kinds = nodes
            .iter()
            .map(|(kind, _, _)| *kind as i64)
            .collect::<Vec<_>>();
        let payload = nodes.iter().map(|(_, value, _)| *value).collect::<Vec<_>>();
        let children = nodes.iter().map(|(_, _, count)| *count).collect::<Vec<_>>();
        try_compile_expr(
            schema,
            &kinds,
            &payload,
            &children,
            &[divisor, multiple],
            &[],
            &[],
            0,
        )
        .unwrap()
    }

    #[test]
    fn planner_int_result_wrappers_reach_the_rounding_kernel() {
        let input = Int32Array::from_iter(
            [
                None,
                Some(i32::MIN),
                Some(i32::MAX),
                Some(-31),
                Some(-1),
                Some(0),
                Some(31),
            ]
            .into_iter()
            .cycle()
            .take(68),
        )
        .slice(1, 67);
        let batch =
            RecordBatch::try_from_iter(vec![("value", Arc::new(input.clone()) as ArrayRef)])
                .unwrap();
        for casts in [0, 1, 2] {
            for divisor in [1, -1, 15, -15, i32::MIN, i32::MAX] {
                let expr = rounding(
                    &batch.schema(),
                    CastTarget::Integer as i64,
                    casts,
                    i64::from(divisor),
                    i64::from(divisor),
                );
                assert!(
                    expr.to_string().contains("flink_integer_round_to_multiple"),
                    "{expr}"
                );
                assert!(!expr.to_string().contains("flink_integer_divide"), "{expr}");
                let expected = Int32Array::from_iter(input.iter().map(|value| {
                    value.map(|value| value.wrapping_div(divisor).wrapping_mul(divisor))
                }));
                let output = expr
                    .evaluate(&batch)
                    .unwrap()
                    .into_array(batch.num_rows())
                    .unwrap();
                assert_eq!(
                    output.as_ref(),
                    &expected,
                    "divisor {divisor}, wrappers {casts}"
                );
                let empty = expr
                    .evaluate(&batch.slice(0, 0))
                    .unwrap()
                    .into_array(0)
                    .unwrap();
                assert_eq!(empty.data_type(), &DataType::Int32);
                assert_eq!(empty.len(), 0);
            }
        }
    }

    #[test]
    fn genuine_narrowing_and_different_multipliers_keep_their_steps() {
        let input = Int32Array::from(vec![None, Some(i32::MIN), Some(3000), Some(-3000)]);
        let batch =
            RecordBatch::try_from_iter(vec![("value", Arc::new(input.clone()) as ArrayRef)])
                .unwrap();
        let expr = rounding(&batch.schema(), CastTarget::Tinyint as i64, 1, 15, 15);
        assert!(
            !expr.to_string().contains("flink_integer_round_to_multiple"),
            "{expr}"
        );
        let expected = Int32Array::from_iter(
            input
                .iter()
                .map(|value| value.map(|value| i32::from((value / 15) as i8).wrapping_mul(15))),
        );
        assert_eq!(
            expr.evaluate(&batch)
                .unwrap()
                .into_array(batch.num_rows())
                .unwrap()
                .as_ref(),
            &expected
        );

        let expr = rounding(&batch.schema(), CastTarget::Integer as i64, 1, 15, 5);
        assert!(
            !expr.to_string().contains("flink_integer_round_to_multiple"),
            "{expr}"
        );
        let expected = Int32Array::from_iter(
            input
                .iter()
                .map(|value| value.map(|v| (v / 15).wrapping_mul(5))),
        );
        assert_eq!(
            expr.evaluate(&batch)
                .unwrap()
                .into_array(batch.num_rows())
                .unwrap()
                .as_ref(),
            &expected
        );

        let input = Int64Array::from(vec![None, Some(i64::MIN), Some(i64::MAX), Some(45)]);
        let batch =
            RecordBatch::try_from_iter(vec![("value", Arc::new(input.clone()) as ArrayRef)])
                .unwrap();
        let expr = rounding(&batch.schema(), CastTarget::Integer as i64, 1, 15, 15);
        assert!(
            !expr.to_string().contains("flink_integer_round_to_multiple"),
            "{expr}"
        );
        let expected = Int32Array::from_iter(
            input
                .iter()
                .map(|value| value.map(|v| ((v / 15) as i32).wrapping_mul(15))),
        );
        assert_eq!(
            expr.evaluate(&batch)
                .unwrap()
                .into_array(batch.num_rows())
                .unwrap()
                .as_ref(),
            &expected
        );
    }

    #[test]
    fn zero_divisor_preserves_errors_and_null_only_batches() {
        let batch = RecordBatch::try_from_iter(vec![(
            "value",
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
        )])
        .unwrap();
        let expr = rounding(&batch.schema(), CastTarget::Integer as i64, 1, 0, 0);
        assert!(
            !expr.to_string().contains("flink_integer_round_to_multiple"),
            "{expr}"
        );
        assert!(expr.evaluate(&batch).is_err());
        let missing = RecordBatch::try_from_iter(vec![(
            "value",
            Arc::new(Int32Array::new_null(3)) as ArrayRef,
        )])
        .unwrap();
        let output = expr.evaluate(&missing).unwrap().into_array(3).unwrap();
        assert_eq!(output.null_count(), 3);
    }
}

#[cfg(test)]
mod certified_builtin_tests {
    use super::*;
    use crate::calc::CalcExpression;

    #[test]
    fn compiled_regex_cardinality_executes_without_a_jvm_evaluator() {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "text",
                Arc::new(StringArray::from(vec![Some("ababa"), Some("bb"), None])) as ArrayRef,
            ),
            (
                "pattern",
                Arc::new(StringArray::from(vec!["(a)", "(a)", "(a)"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let expr = try_compile_expr(
            &batch.schema(),
            &[
                ExpressionKind::CertifiedBuiltin as i64,
                ExpressionKind::InputRef as i64,
                ExpressionKind::InputRef as i64,
            ],
            &[0, 0, 1],
            &[2, 0, 0],
            &[
                i64::from(i32::MAX),
                2,
                certified_op::REGEXP_ARRAY_CARDINALITY,
            ],
            &[],
            &[],
            0,
        )
        .unwrap();
        assert_eq!(
            expr.evaluate(&batch)
                .unwrap()
                .into_array(batch.num_rows())
                .unwrap()
                .as_ref(),
            &Int32Array::from(vec![Some(3), Some(0), None])
        );
    }

    #[test]
    fn hive_trim_certificate_lowers_only_enabled_utf8_input() {
        use arrow::array::BooleanArray;

        for (datatype, certificate, native) in [
            (DataType::Utf8, certified_op::HIVE_TRIM_EMPTY, true),
            (DataType::Utf8, 0, false),
            (DataType::Binary, certified_op::HIVE_TRIM_EMPTY, false),
        ] {
            let schema = Arc::new(Schema::new(vec![Field::new("text", datatype, true)]));
            let expr = try_compile_expr(
                &schema,
                &[
                    ExpressionKind::CertifiedBuiltin as i64,
                    ExpressionKind::InputRef as i64,
                ],
                &[0, 0],
                &[1, 0],
                &[i64::from(i32::MAX), 4, certificate],
                &[],
                &[],
                0,
            )
            .unwrap();
            if native {
                assert!(
                    expr.to_string().contains("flink_trimmed_is_empty"),
                    "{expr}"
                );
                let spaces = " ".repeat(65);
                let batch = RecordBatch::try_new(
                    schema,
                    vec![Arc::new(StringArray::from(vec![
                        Some(""),
                        Some(spaces.as_str()),
                        None,
                        Some(" \u{a0} "),
                    ]))],
                )
                .unwrap();
                assert_eq!(
                    expr.evaluate(&batch)
                        .unwrap()
                        .into_array(batch.num_rows())
                        .unwrap()
                        .as_ref(),
                    &BooleanArray::from(vec![Some(true), Some(true), None, Some(false)])
                );
            } else {
                assert!(expr.to_string().contains("jvm_udf"), "{expr}");
            }
        }
    }

    #[test]
    fn compiles_case_concat_to_a_single_kernel() {
        use arrow::array::BooleanArray;

        let schema = Arc::new(Schema::new(vec![
            Field::new("predicate", DataType::Boolean, true),
            Field::new("plain", DataType::Utf8, true),
            Field::new("prefix", DataType::Utf8, true),
        ]));
        let input = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(BooleanArray::from(vec![
                    Some(false),
                    Some(true),
                    None,
                    Some(false),
                    Some(true),
                    Some(false),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("skip"),
                    Some("字"),
                    Some("😀"),
                    Some("skip"),
                    None,
                    None,
                ])),
                Arc::new(StringArray::from(vec![
                    Some("skip"),
                    None,
                    Some("主機"),
                    None,
                    Some("skip"),
                    Some("x"),
                ])),
            ],
        )
        .unwrap()
        .slice(1, 5);
        let kinds = [
            ExpressionKind::Call,
            ExpressionKind::InputRef,
            ExpressionKind::InputRef,
            ExpressionKind::Call,
            ExpressionKind::InputRef,
            ExpressionKind::LitString,
            ExpressionKind::InputRef,
        ]
        .map(|kind| kind as i64);
        let expr = try_compile_expr(
            &schema,
            &kinds,
            &[scalar_op::CASE, 0, 1, scalar_op::CONCAT, 2, 0, 1],
            &[3, 0, 0, 3, 0, 0, 0],
            &[],
            &[],
            &[Some(",".into())],
            0,
        )
        .unwrap();
        assert!(expr.to_string().contains("flink_case_concat"), "{expr}");
        assert_eq!(
            expr.evaluate(&input)
                .unwrap()
                .into_array(input.num_rows())
                .unwrap()
                .as_ref(),
            &StringArray::from(vec![Some("字"), Some("主機,😀"), None, None, None])
        );
    }

    #[test]
    fn default_trim_length_zero_compiles_to_a_blank_predicate() {
        use arrow::array::{BinaryArray, BooleanArray};

        let spaces = " ".repeat(65);
        let text = [
            Some(""),
            Some(spaces.as_str()),
            None,
            Some(" \t "),
            Some(" 中 "),
        ];
        let utf8: ArrayRef = Arc::new(StringArray::from(text.to_vec()));
        let bytes: ArrayRef = Arc::new(BinaryArray::from_iter(
            text.map(|value| value.map(str::as_bytes)),
        ));
        for array in [utf8, bytes] {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "source",
                array.data_type().clone(),
                true,
            )]));
            let input = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
            let operands = [
                (ExpressionKind::Call, scalar_op::CHAR_LENGTH, 1),
                (ExpressionKind::Call, scalar_op::TRIM_WHITESPACE, 1),
                (ExpressionKind::InputRef, 0, 0),
                (ExpressionKind::LitInt, 0, 0),
            ];
            for rotate in [0, 3] {
                let mut operands = operands;
                operands.rotate_left(rotate);
                let nodes = [(ExpressionKind::Call, scalar_op::EQUAL, 2)]
                    .into_iter()
                    .chain(operands);
                let (mut kinds, mut payload, mut child_counts) = (vec![], vec![], vec![]);
                for (kind, value, count) in nodes {
                    kinds.push(kind as i64);
                    payload.push(value);
                    child_counts.push(count);
                }
                let expr =
                    try_compile_expr(&schema, &kinds, &payload, &child_counts, &[0], &[], &[], 0)
                        .unwrap();
                assert!(
                    expr.to_string().contains("flink_trimmed_is_empty"),
                    "{expr}"
                );
                assert_eq!(
                    expr.evaluate(&input)
                        .unwrap()
                        .into_array(input.num_rows())
                        .unwrap()
                        .as_ref(),
                    &BooleanArray::from(vec![
                        Some(true),
                        Some(true),
                        None,
                        Some(false),
                        Some(false)
                    ])
                );
            }
        }
    }

    #[test]
    fn compiled_growing_padding_replacements_do_not_call_the_jvm() {
        use streamfusion_bridge::string_cache::{string_cache_array, string_cache_field};

        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("s", DataType::Utf8, true),
                Field::new("n", DataType::Int64, false),
                Field::new("p", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("skip"),
                    Some("a?"),
                    Some("a?"),
                    None,
                    Some("\u{1f600}"),
                ])),
                Arc::new(arrow::array::Int64Array::from(vec![0, 8, 1, 4, 3])),
                Arc::new(StringArray::from(vec!["", "x?", "x?", "y", "\u{1f600}"])),
            ],
        )
        .unwrap()
        .slice(1, 4);
        for cached in [false, true] {
            let input = if cached {
                let mut fields = input.schema().fields().to_vec();
                let mut columns = input.columns().to_vec();
                for (index, values) in [
                    (
                        0,
                        vec![Some(&[97, 63][..]), Some(&[97, 63][..]), None, None],
                    ),
                    (
                        2,
                        vec![
                            Some(&[120, 63][..]),
                            Some(&[120, 63][..]),
                            Some(&[121][..]),
                            None,
                        ],
                    ),
                ] {
                    let cache = string_cache_array(values);
                    fields.push(Arc::new(string_cache_field(
                        index,
                        cache.data_type().clone(),
                    )));
                    columns.push(cache);
                }
                RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
            } else {
                input.clone()
            };
            for operation in [26, 27] {
                let mut calc = CalcExpression {
                    kinds: vec![44, 0, 0, 0, 3, 3],
                    payload: vec![0, 0, 1, 2, 0, 1],
                    child_counts: vec![5, 0, 0, 0, 0, 0],
                    longs: vec![999, 0, operation],
                    doubles: vec![],
                    strings: vec![Some("?".into()), Some("Z".into())],
                    projection_roots: vec![0],
                    condition_root: -1,
                    output_names: vec!["v".into()],
                    compiled: None,
                };
                for _ in 0..2 {
                    let result = calc.evaluate(input.clone());
                    assert_eq!(
                        result.column(0).as_ref(),
                        &StringArray::from(vec![
                            Some(if operation == 26 {
                                "xZxZxZaZ"
                            } else {
                                "aZxZxZxZ"
                            }),
                            Some("a"),
                            None,
                            Some(if operation == 26 {
                                "?\u{1f600}"
                            } else {
                                "\u{1f600}?"
                            }),
                        ])
                    );
                }
                assert_eq!(calc.evaluate(input.slice(0, 0)).num_rows(), 0);
            }
        }
    }

    #[test]
    fn compiled_growing_padding_comparisons_do_not_call_the_jvm() {
        for operation in [20, 21, 23, 24] {
            let input = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("s", DataType::Utf8, true),
                    Field::new("n", DataType::Int64, false),
                    Field::new("p", DataType::Utf8, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![
                        Some("skip"),
                        Some("a"),
                        Some("a"),
                        None,
                    ])),
                    Arc::new(arrow::array::Int64Array::from(vec![5, 5, 6, 5])),
                    Arc::new(StringArray::from(vec!["x", "xy", "xy", "xy"])),
                ],
            )
            .unwrap()
            .slice(1, 3);
            let mut calc = CalcExpression {
                kinds: vec![44, 0, 0, 0, 3],
                payload: vec![0, 0, 1, 2, 0],
                child_counts: vec![4, 0, 0, 0, 0],
                longs: vec![999, 4, operation],
                doubles: vec![],
                strings: vec![Some(
                    if (operation - 20) % 3 == 0 {
                        "xyxya"
                    } else {
                        "axyxy"
                    }
                    .into(),
                )],
                projection_roots: vec![0],
                condition_root: -1,
                output_names: vec!["v".into()],
                compiled: None,
            };
            for _ in 0..2 {
                let result = calc.evaluate(input.clone());
                assert_eq!(
                    result.column(0).as_ref(),
                    &arrow::array::BooleanArray::from(vec![
                        Some(operation < 23),
                        Some(operation >= 23),
                        None
                    ])
                );
            }
            assert_eq!(calc.evaluate(input.slice(0, 0)).num_rows(), 0);
        }
    }

    #[test]
    fn compiled_integer_split_index_does_not_call_the_jvm() {
        use arrow::array::Int32Array;
        use streamfusion_bridge::string_cache::{string_cache_array, string_cache_field};

        let sources: Vec<_> = (1..=255)
            .map(|delimiter| {
                format!(
                    "\u{1f600}{}\u{4e2d}{}",
                    char::from(delimiter),
                    char::from(delimiter)
                )
            })
            .collect();
        let units: Vec<_> = sources
            .iter()
            .map(|s| s.encode_utf16().collect::<Vec<_>>())
            .collect();
        let strings = Arc::new(StringArray::from(sources)) as ArrayRef;
        let cache = string_cache_array(units.iter().map(|units| Some(units.as_slice())));
        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("s", DataType::Utf8, false),
                Field::new("delimiter", DataType::Int32, false),
                Field::new("index", DataType::Int32, false),
                string_cache_field(0, cache.data_type().clone()),
            ])),
            vec![
                strings,
                Arc::new(Int32Array::from_iter_values(1..=255)),
                Arc::new(Int32Array::from(vec![1; 255])),
                cache,
            ],
        )
        .unwrap()
        .slice(1, 254);
        let mut calc = CalcExpression {
            kinds: vec![44, 0, 0, 0],
            payload: vec![0, 0, 1, 2],
            child_counts: vec![3, 0, 0, 0],
            longs: vec![-1, 0, 11],
            doubles: vec![],
            strings: vec![],
            projection_roots: vec![0],
            condition_root: -1,
            output_names: vec!["v".into()],
            compiled: None,
        };
        for _ in 0..2 {
            let result = calc.evaluate(input.clone());
            assert_eq!(
                result.column(0).as_ref(),
                &StringArray::from(vec!["\u{4e2d}"; 254])
            );
        }
        assert_eq!(calc.evaluate(input.slice(0, 0)).num_rows(), 0);
    }

    #[test]
    fn compiled_string_consumers_keep_utf16_without_a_jvm() {
        use streamfusion_bridge::string_cache::{string_cache_array, string_cache_field};
        for cached in [false, true] {
            for operation in 20..=28 {
                let producer = (operation - 20) % 3;
                let replace = operation >= 26;
                let mut fields = vec![Field::new("s", DataType::Utf8, true)];
                let mut columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec![
                    Some("unused"),
                    Some(if cached && replace { "a" } else { "\u{1f600}" }),
                    Some("?"),
                    None,
                ]))];
                if cached {
                    let cache = string_cache_array([
                        Some(&[117_u16][..]),
                        Some(if replace {
                            &[97][..]
                        } else {
                            &[0xd83d, 0xde00][..]
                        }),
                        Some(&[63][..]),
                        None,
                    ]);
                    fields.push(string_cache_field(0, cache.data_type().clone()));
                    columns.push(cache);
                }
                let input = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                    .unwrap()
                    .slice(1, 3);
                let mut kinds = vec![44, 0];
                let mut payload = vec![0, 0];
                let mut children = vec![if replace { 5 } else { 4 }, 0];
                let longs = vec![
                    999,
                    if replace { 0 } else { 4 },
                    operation,
                    if producer == 2 { 2 } else { 1 },
                ];
                let strings = vec![
                    Some(if producer == 2 { "" } else { "x" }.into()),
                    Some("?".into()),
                    Some("Z".into()),
                ];
                for (kind, argument) in if producer == 2 {
                    [(3, 0), (1, 3)]
                } else {
                    [(1, 3), (3, 0)]
                } {
                    kinds.push(kind);
                    payload.push(argument);
                    children.push(0);
                }
                kinds.push(3);
                payload.push(1);
                children.push(0);
                if replace {
                    kinds.push(3);
                    payload.push(2);
                    children.push(0);
                }
                let mut calc = CalcExpression {
                    kinds,
                    payload,
                    child_counts: children,
                    longs,
                    doubles: vec![],
                    strings,
                    projection_roots: vec![0],
                    condition_root: -1,
                    output_names: vec!["v".into()],
                    compiled: None,
                };
                for _ in 0..2 {
                    let result = calc.evaluate(input.clone());
                    if replace {
                        assert_eq!(
                            result.column(0).as_ref(),
                            &StringArray::from(vec![
                                Some(if cached { "a" } else { "?" }),
                                Some("Z"),
                                None
                            ])
                        );
                    } else {
                        let unequal = operation >= 23;
                        assert_eq!(
                            result.column(0).as_ref(),
                            &arrow::array::BooleanArray::from(vec![
                                Some(unequal),
                                Some(!unequal),
                                None
                            ])
                        );
                    }
                }
                assert_eq!(calc.evaluate(input.slice(0, 0)).num_rows(), 0);
            }
        }
    }

    #[test]
    fn compiled_batches_execute_certified_kernels_without_a_jvm() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        for (operation, code, constant, expected) in [
            (3, 0, "[0-9]+", "123"),
            (6, 0, "[0-9]+", "123"),
            (9, 0, "PATH", "/abc123"),
            (9, 0, "PATH", "/中"),
            (10, 0, "123", "n=123"),
        ] {
            let source = match operation {
                9 if expected == "/中" => " URL:HTTPS://[::1]:17/中?x=1 ",
                9 => "http://host/abc123",
                10 => "n=%s",
                _ => "abc123",
            };
            let input = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(StringArray::from(vec![Some(source), None]))],
            )
            .unwrap();
            let mut calc = CalcExpression {
                kinds: vec![44, 0, 3],
                payload: vec![0, 0, 0],
                child_counts: vec![2, 0, 0],
                longs: vec![999, code, operation],
                doubles: vec![],
                strings: vec![Some(constant.into())],
                projection_roots: vec![0],
                condition_root: -1,
                output_names: vec!["v".into()],
                compiled: None,
            };
            let result = calc.evaluate(input);
            assert_eq!(
                result.column(0).as_ref(),
                &StringArray::from(vec![Some(expected), None])
            );
        }
    }

    #[test]
    fn compiled_temporal_certificates_complete_without_jvm_calls() {
        let input = RecordBatch::try_from_iter([
            (
                "seconds",
                Arc::new(arrow::array::Int64Array::from(vec![
                    Some(-1),
                    None,
                    Some(0),
                ])) as ArrayRef,
            ),
            (
                "pattern",
                Arc::new(StringArray::from(vec![
                    Some("yyyy-MM-dd HH:mm:ss"),
                    Some("yyyyMMdd"),
                    Some("yyyyMMddHHmm"),
                ])),
            ),
        ])
        .unwrap();
        let offset_minutes = 330;
        let mut calc = CalcExpression {
            kinds: vec![ExpressionKind::CertifiedBuiltin as i64, 0, 0],
            payload: vec![0, 0, 1],
            child_counts: vec![2, 0, 0],
            longs: vec![
                999,
                0,
                certified_op::FROM_UNIXTIME_RUNTIME_NUMERIC | (offset_minutes << 16),
            ],
            doubles: vec![],
            strings: vec![],
            projection_roots: vec![0],
            condition_root: -1,
            output_names: vec!["v".into()],
            compiled: None,
        };
        assert_eq!(
            calc.evaluate(input).column(0).as_ref(),
            &StringArray::from(vec![
                Some("1970-01-01 05:29:59"),
                None,
                Some("197001010530")
            ])
        );
    }

    #[test]
    fn compiled_raw_json_constructors_use_rust_without_a_registered_evaluator() {
        let input = RecordBatch::try_from_iter([(
            "s",
            Arc::new(StringArray::from(vec![
                Some(r#"{"z":[true,1.2300],"a":null}"#),
                None,
            ])) as ArrayRef,
        )])
        .unwrap();
        for (operation, key, columns, result, empty) in [
            (
                certified_op::JSON_RAW_ARRAY_ABSENT,
                None,
                1,
                r#"[{"a":null,"z":[true,1.2300]}]"#,
                "[]",
            ),
            (
                certified_op::JSON_RAW_OBJECT_ABSENT,
                Some("x"),
                1,
                r#"{"x":{"a":null,"z":[true,1.2300]}}"#,
                "{}",
            ),
            (
                certified_op::JSON_RAW_ARRAY_ABSENT,
                None,
                2,
                r#"[{"a":null,"z":[true,1.2300]},{"a":null,"z":[true,1.2300]}]"#,
                "[]",
            ),
        ] {
            let mut kinds = vec![ExpressionKind::CertifiedBuiltin as i64];
            if key.is_some() {
                kinds.push(ExpressionKind::LitString as i64);
            }
            kinds.extend(std::iter::repeat_n(
                ExpressionKind::InputRef as i64,
                columns,
            ));
            let mut child_counts = vec![0; kinds.len()];
            child_counts[0] = kinds.len() as i64 - 1;
            let mut calc = CalcExpression {
                payload: vec![0; kinds.len()],
                kinds,
                child_counts,
                longs: vec![i64::from(i32::MAX), 0, operation],
                doubles: vec![],
                strings: key.into_iter().map(|value| Some(value.into())).collect(),
                projection_roots: vec![0],
                condition_root: -1,
                output_names: vec!["raw".into()],
                compiled: None,
            };
            assert_eq!(
                calc.evaluate(input.clone()).column(0).as_ref(),
                &StringArray::from(vec![result, empty])
            );
        }
    }

    #[test]
    fn compiled_runtime_json_path_uses_rust_without_a_registered_evaluator() {
        let input = RecordBatch::try_from_iter([
            (
                "s",
                Arc::new(StringArray::from(vec![
                    Some(r#"{"a":[1,"last"],"b":true}"#),
                    Some(r#"{"a":[1,"last"],"b":true}"#),
                    Some("malformed"),
                    None,
                    Some(r#"{"a":[1.2300,"last"],"b":true}"#),
                ])) as ArrayRef,
            ),
            (
                "p",
                Arc::new(StringArray::from(vec![
                    "strict $.a[-1]",
                    "$.b",
                    "lax $.a",
                    "$",
                    "$.a",
                ])) as ArrayRef,
            ),
        ])
        .unwrap();
        let represented =
            RecordBatch::try_from_iter(input.schema().fields().iter().zip(input.columns()).map(
                |(field, column)| {
                    let strings = column.as_any().downcast_ref::<StringArray>().unwrap();
                    let units = strings
                        .iter()
                        .map(|text| text.map(|text| text.encode_utf16().collect::<Vec<_>>()))
                        .collect::<Vec<_>>();
                    let java = streamfusion_bridge::string_cache::string_cache_array(
                        units.iter().map(Option::as_deref),
                    );
                    let fields = vec![
                        Field::new("utf8", DataType::Utf8, true).with_metadata(
                            [("streamfusion.nested-string".into(), "1".into())].into(),
                        ),
                        Field::new("java", java.data_type().clone(), true),
                        Field::new("array_copy_class", DataType::Int8, true),
                    ];
                    let array: ArrayRef = Arc::new(StructArray::new(
                        fields.into(),
                        vec![
                            column.clone(),
                            Arc::new(java),
                            Arc::new(arrow::array::Int8Array::from(vec![0; strings.len()])),
                        ],
                        strings.nulls().cloned(),
                    ));
                    (field.name(), array)
                },
            ))
            .unwrap();
        let expected_value = [Some("last"), Some("true"), None, None, None];
        let expected_query = [None, None, None, None, Some(r#"[1.2300,"last"]"#)];
        for (operation, expected) in [
            (certified_op::JSON_VALUE_RUNTIME_PATH, expected_value),
            (certified_op::JSON_VALUE_RUNTIME_PATH_LEGACY, expected_value),
            (certified_op::JSON_QUERY_RUNTIME_PATH, expected_query),
        ] {
            let mut calc = CalcExpression {
                kinds: vec![
                    ExpressionKind::CertifiedBuiltin as i64,
                    ExpressionKind::InputRef as i64,
                    ExpressionKind::InputRef as i64,
                ],
                payload: vec![0, 0, 1],
                child_counts: vec![2, 0, 0],
                longs: vec![i64::from(i32::MAX), 0, operation],
                doubles: vec![],
                strings: vec![],
                projection_roots: vec![0],
                condition_root: -1,
                output_names: vec!["v".into()],
                compiled: None,
            };
            for batch in [&input, &represented] {
                assert_eq!(
                    calc.evaluate(batch.clone()).column(0).as_ref(),
                    &StringArray::from_iter(expected)
                );
            }
        }
    }

    #[test]
    fn compiled_runtime_charset_certificates_need_no_jvm_callback() {
        use arrow::array::BinaryArray;
        let payloads = BinaryArray::from_iter([
            Some(&[0xd6, 0xd0][..]),
            Some(&[0x80, 0xe9][..]),
            Some(&[0xff, 0xfe, 0x41, 0][..]),
            None,
        ]);
        let names = Arc::new(StringArray::from(vec![
            "CP936", "cp1252", "Unicode", "invalid",
        ]));
        let inputs = [
            (
                certified_op::ENCODE_CHARSET,
                14,
                Arc::new(StringArray::from(vec![
                    Some("中"),
                    Some("€é"),
                    Some("A"),
                    None,
                ])) as ArrayRef,
                Arc::new(BinaryArray::from_iter([
                    Some(&[0xd6, 0xd0][..]),
                    Some(&[0x80, 0xe9][..]),
                    Some(&[0xfe, 0xff, 0, 0x41][..]),
                    None,
                ])) as ArrayRef,
            ),
            (
                certified_op::DECODE_CHARSET,
                0,
                Arc::new(payloads) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("中"),
                    Some("€é"),
                    Some("A"),
                    None,
                ])) as ArrayRef,
            ),
        ];
        for (operation, code, values, expected) in inputs {
            let schema = Arc::new(Schema::new(vec![
                Field::new("value", values.data_type().clone(), true),
                Field::new("charset", DataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(schema, vec![values, names.clone()]).unwrap();
            let mut calc = CalcExpression {
                kinds: vec![44, 0, 0],
                payload: vec![0, 0, 1],
                child_counts: vec![2, 0, 0],
                longs: vec![999, code, operation],
                doubles: vec![],
                strings: vec![],
                projection_roots: vec![0],
                condition_root: -1,
                output_names: vec!["v".into()],
                compiled: None,
            };
            assert_eq!(calc.evaluate(batch.clone()).column(0), &expected);
            assert_eq!(calc.evaluate(batch.slice(0, 0)).num_rows(), 0);
        }
    }

    #[test]
    fn ascii_case_uses_cache_state_without_a_jvm() {
        use streamfusion_bridge::string_cache::{
            string_cache_array, string_cache_field, JavaStringCacheColumn,
        };
        let cache = string_cache_array([None, None, Some(&[65, 122][..]), None]);
        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("s", DataType::Utf8, true),
                string_cache_field(0, cache.data_type().clone()),
            ])),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("skip"),
                    Some("Ii"),
                    Some("By"),
                    None,
                ])),
                cache,
            ],
        )
        .unwrap()
        .slice(1, 3);
        for (upper, cold, cached) in [(1, "II", "AZ"), (0, "ii", "az")] {
            let mut calc = CalcExpression {
                kinds: vec![ExpressionKind::RepresentedStringCase as i64, 0],
                payload: vec![0, 0],
                child_counts: vec![1, 0],
                longs: vec![upper, 1, 0, 0], // mode, mapping length, break rules length, locale
                doubles: vec![],
                strings: vec![],
                projection_roots: vec![0],
                condition_root: -1,
                output_names: vec!["v".into()],
                compiled: None,
            };
            let result = calc.evaluate(input.clone());
            let value = result
                .column(0)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            assert_eq!(
                value.column(0).as_ref(),
                &StringArray::from(vec![Some(cold), Some(cached), None])
            );
            let output_cache = JavaStringCacheColumn::new(value.column(1));
            assert!(output_cache.value(0).is_none());
            assert_eq!(
                output_cache.value(1),
                Some(cached.encode_utf16().collect::<Vec<_>>().as_slice())
            );
        }
    }

    #[test]
    fn runtime_sql_trim_executes_each_direction_without_a_jvm() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("set", DataType::Utf8, true),
            Field::new("source", DataType::Utf8, true),
        ]));
        let input = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![
                    Some("unused"),
                    Some("ab"),
                    None,
                    Some("ab"),
                    Some("中🙂"),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("unused"),
                    Some("abXYZba"),
                    Some("XYZ"),
                    None,
                    Some("中🙂XYZ🙂中"),
                ])),
            ],
        )
        .unwrap()
        .slice(1, 4);
        for (operation, ascii, unicode) in [
            (certified_op::TRIM, "XYZ", "XYZ"),
            (certified_op::LTRIM, "XYZba", "XYZ🙂中"),
            (certified_op::RTRIM, "abXYZ", "中🙂XYZ"),
        ] {
            let mut calc = CalcExpression {
                kinds: vec![44, 0, 0],
                payload: vec![0, 0, 1],
                child_counts: vec![2, 0, 0],
                longs: vec![999, 0, operation],
                doubles: vec![],
                strings: vec![],
                projection_roots: vec![0],
                condition_root: -1,
                output_names: vec!["v".into()],
                compiled: None,
            };
            assert_eq!(
                calc.evaluate(input.clone()).column(0).as_ref(),
                &StringArray::from(vec![Some(ascii), None, None, Some(unicode)])
            );
            assert_eq!(calc.evaluate(input.slice(0, 0)).num_rows(), 0);
        }
    }

    #[test]
    fn byte_backed_runtime_trim_keeps_malformed_bytes_without_a_jvm() {
        use arrow::array::BinaryArray;
        use streamfusion_bridge::string_cache::{string_cache_array, string_cache_field};
        let cache = string_cache_array([None, Some(&[32, 97, 98][..]), None]);
        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("set", DataType::Binary, true),
                Field::new("source", DataType::Binary, true),
                string_cache_field(0, cache.data_type().clone()),
            ])),
            vec![
                Arc::new(BinaryArray::from(vec![
                    &b" ab"[..],
                    &b" ab"[..],
                    &b" ab"[..],
                ])),
                Arc::new(BinaryArray::from(vec![
                    Some(&b" \xff "[..]),
                    Some(&b" abXYZba "[..]),
                    None,
                ])),
                cache,
            ],
        )
        .unwrap();
        let mut calc = CalcExpression {
            kinds: vec![44, 0, 0],
            payload: vec![0, 0, 1],
            child_counts: vec![2, 0, 0],
            longs: vec![999, 14, certified_op::TRIM],
            doubles: vec![],
            strings: vec![],
            projection_roots: vec![0],
            condition_root: -1,
            output_names: vec!["v".into()],
            compiled: None,
        };
        let result = calc.evaluate(input.clone());
        assert_eq!(
            result.column(0).as_ref(),
            &BinaryArray::from(vec![Some(&b"\xff"[..]), Some(&b"XYZ"[..]), None]),
        );
        assert_eq!(
            result.schema_ref().field(0).metadata()["streamfusion.logical_string"],
            "1"
        );
        assert_eq!(calc.evaluate(input.slice(0, 0)).num_rows(), 0);
    }

    #[test]
    fn string_cache_certificate_survives_positional_schema_names() {
        let cache = streamfusion_bridge::string_cache::string_cache_array([Some(&[65_u16][..])]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            streamfusion_bridge::string_cache::string_cache_field(0, cache.data_type().clone()),
        ]));
        let input =
            RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["A"])), cache])
                .unwrap();
        let mut calc = CalcExpression {
            kinds: vec![44, 0, 3],
            payload: vec![0, 0, 0],
            child_counts: vec![2, 0, 0],
            longs: vec![999, 4, 1],
            doubles: vec![],
            strings: vec![Some(".".into())],
            projection_roots: vec![0],
            condition_root: -1,
            output_names: vec!["v".into()],
            compiled: None,
        };
        let result = calc.evaluate(input);
        assert_eq!(
            result.column(0).as_ref(),
            &arrow::array::BooleanArray::from(vec![true])
        );
    }
}

#[cfg(test)]
mod uuid_tests {
    use super::*;
    use crate::calc::CalcExpression;

    fn projection() -> CalcExpression {
        CalcExpression {
            kinds: vec![6, 6],
            payload: vec![166, 166],
            child_counts: vec![0, 0],
            longs: vec![],
            doubles: vec![],
            strings: vec![],
            projection_roots: vec![0, 1],
            condition_root: -1,
            output_names: vec!["a".into(), "b".into()],
            compiled: None,
        }
    }

    fn input(rows: usize) -> RecordBatch {
        RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .unwrap()
    }

    #[test]
    fn uuid_is_volatile_per_row_call_site_and_batch_without_input_columns() {
        let mut calc = projection();
        let mut seen = std::collections::HashSet::new();
        for rows in [0, 1, 127, 1024, 127] {
            let output = calc.evaluate(input(rows));
            assert_eq!(output.num_rows(), rows);
            assert_eq!(output.num_columns(), 2);
            for array in output.columns() {
                let values = array.as_any().downcast_ref::<StringArray>().unwrap();
                assert_eq!(values.null_count(), 0);
                for value in values.iter().flatten() {
                    let bytes = value.as_bytes();
                    assert_eq!(bytes.len(), 36);
                    assert_eq!(bytes[14], b'4');
                    assert!(b"89ab".contains(&bytes[19]));
                    for (index, byte) in bytes.iter().enumerate() {
                        if [8, 13, 18, 23].contains(&index) {
                            assert_eq!(*byte, b'-');
                        } else {
                            assert!(byte.is_ascii_digit() || (b'a'..=b'f').contains(byte));
                        }
                    }
                    assert!(seen.insert(value.to_owned()));
                }
            }
        }
    }

    #[test]
    fn all_filtered_projection_keeps_empty_uuid_columns() {
        let mut calc = projection();
        calc.kinds.push(4);
        calc.payload.push(0);
        calc.child_counts.push(0);
        calc.longs.push(0);
        calc.condition_root = 2;
        let output = calc.evaluate(input(1024));
        assert_eq!(output.num_rows(), 0);
        assert_eq!(output.num_columns(), 2);
        assert!(output
            .columns()
            .iter()
            .all(|array| array.data_type() == &DataType::Utf8));
    }

    #[test]
    fn uuid_projection_preserves_each_input_changelog_tag() {
        let batch = RecordBatch::try_from_iter(vec![(
            ROW_KIND_COLUMN,
            Arc::new(Int8Array::from(vec![0, 1, 2, 3])) as ArrayRef,
        )])
        .unwrap();
        let result = projection().evaluate(batch);
        assert_eq!(result.num_rows(), 4);
        assert_eq!(row_kind_column(&result).unwrap().values(), &[0, 1, 2, 3]);
    }
}
