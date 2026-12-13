use crate::{logical_input::is_byte_string, *};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::physical_expr::utils::collect_columns;

/// Runs a filter as a full DataFusion plan over a batch from the JVM, keeping rows whose int32
/// column exceeds `threshold`, and exports the surviving column back.
///
/// Unlike a bare expression, a plan executes asynchronously and yields a stream of batches, so a
/// control-plane thread blocks on the shared runtime and pulls that stream to completion. This is
/// the drive model every stateful operator will use; a filter is the simplest plan that exercises
/// it because it actually changes the row count.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_filterGreaterThan<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
    threshold: jint,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let ffi_array = unsafe {
            std::ptr::replace(
                in_array_address as *mut FFI_ArrowArray,
                FFI_ArrowArray::empty(),
            )
        };
        let ffi_schema = unsafe {
            std::ptr::replace(
                in_schema_address as *mut FFI_ArrowSchema,
                FFI_ArrowSchema::empty(),
            )
        };

        let field = Field::try_from(&ffi_schema).expect("failed to import Arrow field");
        let schema = Arc::new(Schema::new(vec![field]));
        let column_name = schema.field(0).name().clone();

        let data = unsafe { import_array_data(ffi_array, &ffi_schema) }
            .expect("failed to import Arrow array");
        let batch = RecordBatch::try_new(schema.clone(), vec![make_array(data)])
            .expect("failed to build batch");

        let result = runtime().block_on(async move {
            let ctx = SessionContext::new();
            let frame = ctx
                .read_batch(batch)
                .expect("failed to read batch")
                .filter(logical_col(&column_name).gt(logical_lit(threshold)))
                .expect("failed to build filter");
            let mut stream = frame
                .execute_stream()
                .await
                .expect("failed to execute plan");
            let mut batches = Vec::new();
            while let Some(batch) = stream.next().await {
                batches.push(batch.expect("failed to pull batch"));
            }
            concat_batches(&schema, &batches).expect("failed to assemble result")
        });

        let out_data = result.column(0).to_data();
        let out_array = FFI_ArrowArray::new(&out_data);
        let out_schema =
            FFI_ArrowSchema::try_from(out_data.data_type()).expect("failed to export Arrow schema");
        unsafe {
            std::ptr::write(out_array_address as *mut FFI_ArrowArray, out_array);
            std::ptr::write(out_schema_address as *mut FFI_ArrowSchema, out_schema);
        }
    })
}

/// A compiled filter predicate held across batches: the decoded expression tree plus the physical
/// expression, which is built once against the first batch's schema and reused for every later
/// batch. This follows Comet — the plan is compiled once at operator construction, not re-planned
/// per batch — and evaluates the predicate directly (no per-batch `SessionContext` or async plan).
pub(crate) struct FilterExpression {
    pub(crate) kinds: Vec<i64>,
    pub(crate) payload: Vec<i64>,
    pub(crate) child_counts: Vec<i64>,
    pub(crate) longs: Vec<i64>,
    pub(crate) doubles: Vec<f64>,
    pub(crate) strings: Vec<Option<String>>,
    pub(crate) compiled: Option<Arc<dyn PhysicalExpr>>,
}

impl FilterExpression {
    /// The physical predicate, decoded and compiled against the schema on first use and cached.
    fn predicate(&mut self, schema: &SchemaRef) -> Arc<dyn PhysicalExpr> {
        if let Some(expr) = &self.compiled {
            return expr.clone();
        }
        let mut cursor = 0usize;
        let logical = build_expr(
            schema,
            &self.kinds,
            &self.payload,
            &self.child_counts,
            &self.longs,
            &self.doubles,
            &self.strings,
            &mut cursor,
        );
        let df_schema =
            Arc::new(DFSchema::try_from(schema.as_ref().clone()).expect("failed to build schema"));
        // Match the planner's logical pipeline: coerce operand types (e.g. an int column against a
        // bigint literal) before building the physical expression, which assumes coerced types.
        let context = SimplifyContext::builder()
            .with_schema(df_schema.clone())
            .build();
        let coerced = ExprSimplifier::new(context)
            .coerce(logical, df_schema.as_ref())
            .expect("failed to coerce predicate");
        let physical = create_physical_expr(&coerced, df_schema.as_ref(), &ExecutionProps::new())
            .expect("failed to compile predicate");
        self.compiled = Some(physical.clone());
        physical
    }

    /// Keeps the rows for which the predicate is true; a null result drops the row, as `WHERE` requires.
    pub(crate) fn filter(&mut self, batch: RecordBatch) -> RecordBatch {
        let predicate = self.predicate(&batch.schema());
        let evaluated = predicate
            .evaluate(&batch)
            .expect_flink("failed to evaluate predicate")
            .into_array(batch.num_rows())
            .expect("failed to materialize predicate");
        let mask = evaluated
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("predicate must be boolean");
        filter_record_batch(&batch, mask).expect("failed to filter batch")
    }
}

/// Compiles a general predicate expression (the JVM's encoded tree) into a reusable handle. The
/// handle owns the compiled plan and must be released with `closeFilterExpression`.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createFilterExpression<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    kinds: JIntArray<'local>,
    payload: JIntArray<'local>,
    child_counts: JIntArray<'local>,
    longs: JLongArray<'local>,
    doubles: JDoubleArray<'local>,
    strings: JObjectArray<'local>,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let expression = FilterExpression {
            kinds: read_int_array(&env, &kinds),
            payload: read_int_array(&env, &payload),
            child_counts: read_int_array(&env, &child_counts),
            longs: read_longs(&env, &longs),
            doubles: read_doubles(&env, &doubles),
            strings: read_strings(&mut env, &strings),
            compiled: None,
        };
        into_handle(expression)
    })
}

/// Filters a batch from the JVM through a compiled predicate handle, exporting the surviving rows.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_filterExpression<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let expression = unsafe { &mut *(handle as *mut FilterExpression) };
        let batch = import_record_batch(in_array_address, in_schema_address);
        let result = expression.filter(batch);
        export_record_batch(result, out_array_address, out_schema_address);
    })
}

/// Releases a compiled predicate handle and its native state.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeFilterExpression<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<FilterExpression>(handle));
    })
}

/// The compiled form of a Calc: an optional filter predicate plus the projection expressions.
pub(crate) struct CompiledCalc {
    condition: Option<Arc<dyn PhysicalExpr>>,
    projections: Vec<Arc<dyn PhysicalExpr>>,
    pub(crate) projection_input_indices: Vec<usize>,
    input_schema: SchemaRef,
    json_reader_inputs: Vec<Arc<dyn PhysicalExpr>>,
}

fn collect_json_reader_inputs(
    expression: &Arc<dyn PhysicalExpr>,
    inputs: &mut Vec<Arc<dyn PhysicalExpr>>,
) -> bool {
    if let Some(function) =
        expression.downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>()
    {
        if function.name() == "jvm_udf" {
            return false;
        }
        if matches!(function.name(), "flink_json_query" | "flink_json_exists")
            || function.name().starts_with("flink_json_value")
            || function.name().starts_with("flink_is_json_")
        {
            if function.args()[0].downcast_ref::<Column>().is_none()
                && function.args()[0]
                    .downcast_ref::<datafusion::physical_expr::expressions::Literal>()
                    .is_none()
            {
                return false;
            }
            inputs.push(function.args()[0].clone());
            return true;
        }
    }
    for child in expression.children() {
        if !collect_json_reader_inputs(child, inputs) {
            return false;
        }
    }
    true
}

fn scheduled_json_inputs(
    condition: Option<&Arc<dyn PhysicalExpr>>,
    projections: &[Arc<dyn PhysicalExpr>],
) -> Vec<Arc<dyn PhysicalExpr>> {
    let mut inputs = Vec::new();
    if condition.is_some_and(|condition| {
        !collect_json_reader_inputs(condition, &mut inputs) || !inputs.is_empty()
    }) {
        return Vec::new();
    }
    for projection in projections {
        let start = inputs.len();
        if !collect_json_reader_inputs(projection, &mut inputs) {
            return Vec::new();
        }
        if start == inputs.len() {
            continue;
        }
        let mut root = projection;
        while let Some(negated) =
            root.downcast_ref::<datafusion::physical_expr::expressions::NotExpr>()
        {
            root = negated.arg();
        }
        if root
            .downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>()
            .is_none_or(|function| {
                !matches!(function.name(), "flink_json_query" | "flink_json_exists")
                    && !function.name().starts_with("flink_json_value")
                    && !function.name().starts_with("flink_is_json_")
            })
        {
            return Vec::new();
        }
    }
    inputs
}

fn remap_projection_columns(
    projection: Arc<dyn PhysicalExpr>,
    input_indices: &[usize],
) -> Arc<dyn PhysicalExpr> {
    let remap: HashMap<usize, usize> = input_indices
        .iter()
        .enumerate()
        .map(|(projected, &original)| (original, projected))
        .collect();
    projection
        .transform_down(|expr| {
            if let Some(column) = expr.downcast_ref::<Column>() {
                let projected = remap
                    .get(&column.index())
                    .copied()
                    .expect("projection input column was not retained");
                return Ok(Transformed::yes(Arc::new(Column::new(
                    column.name(),
                    projected,
                ))));
            }
            Ok(Transformed::no(expr))
        })
        .data()
        .expect("failed to remap Calc projection columns")
}

/// A compiled Calc held across batches: an optional condition and a list of projection expressions
/// (each an encoded tree rooted in the shared pools), built once against the first batch's schema.
/// It filters rows by the condition, then evaluates each projection over the survivors to form the
/// output batch — the general form of the filter-plus-column-subset path, also covering computed
/// columns and constants.
pub(crate) struct CalcExpression {
    pub(crate) kinds: Vec<i64>,
    pub(crate) payload: Vec<i64>,
    pub(crate) child_counts: Vec<i64>,
    pub(crate) longs: Vec<i64>,
    pub(crate) doubles: Vec<f64>,
    pub(crate) strings: Vec<Option<String>>,
    pub(crate) projection_roots: Vec<usize>,
    pub(crate) condition_root: i64,
    pub(crate) output_names: Vec<String>,
    pub(crate) compiled: Option<CompiledCalc>,
}

impl CalcExpression {
    fn is_row_udf(&self) -> bool {
        use crate::expression_protocol::ExpressionKind;
        self.projection_roots.len() == 1
            && matches!(
                ExpressionKind::from_code(self.kinds[self.projection_roots[0]]),
                Some(ExpressionKind::RowUdf | ExpressionKind::CertifiedRowBuiltin)
            )
    }

    fn compiled(&mut self, schema: &SchemaRef) -> &CompiledCalc {
        if self.compiled.is_none() {
            let df_schema =
                DFSchema::try_from(schema.as_ref().clone()).expect("failed to build schema");
            let compile = |root: usize| {
                compile_expr(
                    schema,
                    &df_schema,
                    &self.kinds,
                    &self.payload,
                    &self.child_counts,
                    &self.longs,
                    &self.doubles,
                    &self.strings,
                    root,
                )
            };
            let condition =
                (self.condition_root >= 0).then(|| compile(self.condition_root as usize));
            let projections: Vec<_> = self.projection_roots.iter().map(|&r| compile(r)).collect();
            let mut projection_input_indices: Vec<_> = projections
                .iter()
                .flat_map(collect_columns)
                .map(|column| column.index())
                .collect();
            for projection in &projections {
                if let Some(column) = projection.downcast_ref::<Column>() {
                    if is_byte_string(schema.field(column.index())) {
                        projection_input_indices
                            .extend(string_cache_position(schema, column.index()));
                    }
                }
            }
            if let Ok(row_kind) = schema.index_of(ROW_KIND_COLUMN) {
                projection_input_indices.push(row_kind);
            }
            projection_input_indices.sort_unstable();
            projection_input_indices.dedup();
            let projections: Vec<_> = projections
                .into_iter()
                .map(|projection| remap_projection_columns(projection, &projection_input_indices))
                .collect();
            let json_reader_inputs = scheduled_json_inputs(condition.as_ref(), &projections);
            self.compiled = Some(CompiledCalc {
                condition,
                projections,
                projection_input_indices,
                input_schema: schema.clone(),
                json_reader_inputs,
            });
        }
        self.compiled.as_ref().unwrap()
    }

    pub(crate) fn evaluate(&mut self, batch: RecordBatch) -> RecordBatch {
        let (condition, projections, projection_input_indices, json_reader_inputs) = {
            let compiled = self.compiled(&batch.schema());
            (
                compiled.condition.clone(),
                compiled.projections.clone(),
                compiled.projection_input_indices.clone(),
                compiled.json_reader_inputs.clone(),
            )
        };
        // Flink's generated Calc evaluates its condition first and constructs only the projected
        // row when it passes. Mirror that for a columnar batch: narrow to the projection's input
        // columns before applying the selection, instead of copying every column through
        // filter_record_batch and immediately discarding most of them.
        let projected = if projection_input_indices.is_empty() {
            RecordBatch::try_new_with_options(
                Arc::new(Schema::empty()),
                Vec::new(),
                &arrow::record_batch::RecordBatchOptions::new()
                    .with_row_count(Some(batch.num_rows())),
            )
            .expect("failed to preserve Calc row count without projection inputs")
        } else {
            batch
                .project(&projection_input_indices)
                .expect("failed to prune Calc projection inputs")
        };
        let filtered = match condition {
            Some(predicate) if batch.num_rows() > 0 => {
                let evaluated = predicate
                    .evaluate(&batch)
                    .expect_flink("failed to evaluate condition")
                    .into_array(batch.num_rows())
                    .expect("failed to materialize condition");
                let mask = evaluated
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("condition must be boolean");
                if mask.true_count() == mask.len() {
                    projected
                } else {
                    filter_record_batch(&projected, mask).expect("failed to filter batch")
                }
            }
            _ => projected,
        };
        if self.is_row_udf() {
            let projected = evaluate_projection(&projections[0], &filtered);
            return row_udf_output(
                projected
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .expect("row UDF must return a struct"),
                &self.output_names,
                filtered.column_by_name(ROW_KIND_COLUMN),
            );
        }
        let evaluate = || {
            projections
                .iter()
                .map(|projection| evaluate_projection(projection, &filtered))
                .collect::<Vec<_>>()
        };
        let mut columns = if json_reader_inputs.len() > 1 && filtered.num_rows() > 0 {
            let inputs = json_reader_inputs
                .iter()
                .map(|input| input.evaluate(&filtered))
                .collect::<datafusion::common::Result<Vec<_>>>()
                .expect_flink("failed to prepare shared JSON reader inputs");
            crate::flink_functions::with_projection_readers(&inputs, filtered.num_rows(), evaluate)
                .expect_flink("failed to schedule shared JSON readers")
        } else {
            evaluate()
        };
        let mut fields: Vec<Field> = Vec::with_capacity(projections.len());
        let mut caches = Vec::new();
        for (i, projection) in projections.iter().enumerate() {
            let array = &columns[i];
            let mut field = Field::new(&self.output_names[i], array.data_type().clone(), true);
            if let Some(column) = projection.downcast_ref::<Column>() {
                let index = projection_input_indices[column.index()];
                let input = filtered.schema_ref().field(column.index());
                field = field.with_metadata(input.metadata().clone());
                if is_byte_string(input) {
                    if let Some(cache) = string_cache_column(&filtered, index) {
                        caches.push((
                            string_cache_field(i, cache.data_type().clone()),
                            cache.clone(),
                        ));
                    }
                }
            }
            if array.data_type() == &DataType::Binary {
                use crate::expression_protocol::{certified_op, scalar_op, ExpressionKind};
                let root = self.projection_roots[i];
                let payload = self.payload[root];
                let byte_string = match ExpressionKind::from_code(self.kinds[root]) {
                    Some(ExpressionKind::Call) => {
                        matches!(
                            payload,
                            scalar_op::CONCAT
                                | scalar_op::CONCAT_WS
                                | scalar_op::TRIM_WHITESPACE
                                | scalar_op::LTRIM_WHITESPACE
                                | scalar_op::RTRIM_WHITESPACE
                        )
                    }
                    Some(ExpressionKind::CertifiedBuiltin) => (certified_op::TRIM
                        ..=certified_op::RTRIM)
                        .contains(&self.longs[payload as usize + 2]),
                    Some(ExpressionKind::StringTrim) => true,
                    _ => false,
                };
                if byte_string {
                    field = field
                        .with_metadata([("streamfusion.logical_string".into(), "1".into())].into());
                }
            }
            fields.push(field);
        }
        for (field, values) in caches {
            fields.push(field);
            columns.push(values);
        }
        // Carry the changelog tag through: a Calc transforms each row independently (per-row
        // projection, optional deterministic filter), so a `$row_kind$` column rides through unchanged
        // — filtered alongside the rows by the condition above. This makes the Calc changelog-safe,
        // matching the host's per-row Calc over a retracting stream.
        if let Some(kind) = filtered.column_by_name(ROW_KIND_COLUMN) {
            fields.push(Field::new(ROW_KIND_COLUMN, DataType::Int8, false));
            columns.push(kind.clone());
        }
        RecordBatch::try_new_with_options(
            Arc::new(Schema::new_with_metadata(
                fields,
                filtered.schema().metadata().clone(),
            )),
            columns,
            &arrow::record_batch::RecordBatchOptions::new()
                .with_row_count(Some(filtered.num_rows())),
        )
        .expect("failed to build output")
    }
}

fn evaluate_projection(projection: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> ArrayRef {
    if batch.num_rows() == 0 {
        arrow::array::new_empty_array(
            &projection
                .data_type(batch.schema().as_ref())
                .expect("failed to infer empty projection type"),
        )
    } else {
        projection
            .evaluate(batch)
            .expect_flink("failed to evaluate projection")
            .into_array(batch.num_rows())
            .expect("failed to materialize projection")
    }
}

fn row_udf_output(
    rows: &StructArray,
    names: &[String],
    row_kind: Option<&ArrayRef>,
) -> RecordBatch {
    assert_eq!(rows.num_columns(), names.len(), "row UDF output width");
    // Rejected rows have null children, including NOT NULL outputs. Remove the parent-null
    // rows before exposing those children as top-level RecordBatch columns.
    let selection = rows
        .nulls()
        .filter(|_| rows.null_count() > 0)
        .map(|nulls| BooleanArray::new(nulls.inner().clone(), None));
    let selected_rows = selection.as_ref().map(|selected| {
        arrow::compute::filter(rows, selected).expect("failed to select row UDF output")
    });
    let rows = selected_rows
        .as_ref()
        .map(|selected| selected.as_any().downcast_ref::<StructArray>().unwrap())
        .unwrap_or(rows);
    let mut fields = rows
        .fields()
        .iter()
        .zip(names)
        .map(|(field, name)| field.as_ref().clone().with_name(name))
        .collect::<Vec<_>>();
    let mut columns = rows.columns().to_vec();
    if let Some(kind) = row_kind {
        fields.push(Field::new(ROW_KIND_COLUMN, DataType::Int8, false));
        columns.push(match &selection {
            Some(selected) => arrow::compute::filter(kind, selected)
                .expect("failed to select row UDF changelog tags"),
            None => kind.clone(),
        });
    }
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        columns,
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )
    .expect("failed to build row UDF output")
}

#[cfg(test)]
mod row_udf_tests {
    use super::*;
    use arrow::buffer::NullBuffer;

    #[test]
    fn filtered_byte_string_aliases_keep_their_java_cache() {
        let text = Arc::new(BinaryArray::from(vec![&[0xff][..], b"skip", b"?"]));
        let cache = string_cache_array([None, None, Some(&[0xd800][..])]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("unused", DataType::Int64, false),
            Field::new("keep", DataType::Boolean, false),
            Field::new("text", DataType::Binary, true)
                .with_metadata([("streamfusion.logical_string".into(), "1".into())].into()),
            string_cache_field(2, cache.data_type().clone()),
        ]));
        let input = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2])),
                Arc::new(BooleanArray::from(vec![true, false, true])),
                text,
                cache,
            ],
        )
        .unwrap();
        let mut calc = CalcExpression {
            kinds: vec![0, 0, 0],
            payload: vec![2, 2, 1],
            child_counts: vec![0; 3],
            longs: vec![],
            doubles: vec![],
            strings: vec![],
            projection_roots: vec![0, 1],
            condition_root: 2,
            output_names: vec!["original".into(), "alias".into()],
            compiled: None,
        };
        let output = calc.evaluate(input);
        assert_eq!(output.num_rows(), 2);
        for column in 0..2 {
            let bytes = output
                .column(column)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            assert_eq!(bytes.value(0), &[0xff]);
            assert_eq!(bytes.value(1), b"?");
            let cache = JavaStringCacheColumn::new(string_cache_column(&output, column).unwrap());
            assert_eq!(cache.value(0), None);
            assert_eq!(cache.value(1), Some(&[0xd800][..]));
        }
    }

    #[test]
    fn aliases_reordered_and_repeated_columns_keep_representation_metadata_and_buffers() {
        let arrays: ArrayRef = Arc::new(arrow::array::ListArray::from_iter_primitive::<
            arrow::datatypes::Date32Type,
            _,
            _,
        >([
            Some(vec![Some(-1), None]),
            Some(vec![Some(1)]),
        ]));
        let metadata = [("streamfusion.array-copy".into(), "1".into())].into();
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("unused", DataType::Int64, false),
                Field::new("arrays", arrays.data_type().clone(), true).with_metadata(metadata),
                Field::new("key", DataType::Int32, false)
                    .with_metadata([("role".into(), "key".into())].into()),
            ],
            [("origin".into(), "projection".into())].into(),
        ));
        let input = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![8, 9])),
                arrays.clone(),
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
        )
        .unwrap();
        let mut calc = CalcExpression {
            kinds: vec![0, 0, 0, 1],
            payload: vec![1, 2, 1, 0],
            child_counts: vec![0; 4],
            longs: vec![9],
            doubles: vec![],
            strings: vec![],
            projection_roots: vec![0, 1, 2, 3],
            condition_root: -1,
            output_names: vec!["a".into(), "k".into(), "again".into(), "constant".into()],
            compiled: None,
        };
        let output = calc.evaluate(input);
        assert_eq!(
            output.schema().field(0).metadata(),
            schema.field(1).metadata()
        );
        assert_eq!(
            output.schema().field(1).metadata(),
            schema.field(2).metadata()
        );
        assert_eq!(
            output.schema().field(2).metadata(),
            schema.field(1).metadata()
        );
        assert!(output.schema().field(3).metadata().is_empty());
        assert_eq!(output.schema().metadata(), schema.metadata());
        assert!(Arc::ptr_eq(output.column(0), &arrays));
        assert!(Arc::ptr_eq(output.column(2), &arrays));
    }

    #[test]
    fn rejected_rows_do_not_violate_nonnullable_output_fields() {
        for valid in [vec![true, false, true], vec![false, false, false]] {
            let expected = valid.iter().filter(|&&value| value).count();
            let rows = StructArray::new(
                vec![Field::new("internal", DataType::Int32, false)].into(),
                vec![Arc::new(Int32Array::from(vec![Some(11), None, Some(13)]))],
                Some(NullBuffer::from(valid)),
            );
            let kinds: ArrayRef = Arc::new(Int8Array::from(vec![0, 1, 3]));
            let result = row_udf_output(&rows, &["value".to_owned()], Some(&kinds));
            assert_eq!(result.num_rows(), expected);
            assert!(!result.schema().field(0).is_nullable());
            assert_eq!(result.column(0).null_count(), 0);
            if expected > 0 {
                assert_eq!(result.column(0).as_ref(), &Int32Array::from(vec![11, 13]));
                assert_eq!(result.column(1).as_ref(), &Int8Array::from(vec![0, 3]));
            }
        }
    }

    #[test]
    fn selection_keeps_null_values_and_matching_changelog_tags() {
        let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(11), Some(12), Some(13), None]));
        let rows = StructArray::new(
            vec![Field::new("internal", DataType::Int32, true)].into(),
            vec![values],
            Some(NullBuffer::from(vec![true, false, false, true])),
        );
        let kinds: ArrayRef = Arc::new(Int8Array::from(vec![0, 1, 2, 3]));
        let result = row_udf_output(&rows, &["value".to_owned()], Some(&kinds));
        assert_eq!(result.schema().field(0).name(), "value");
        assert_eq!(result.num_rows(), 2);
        assert_eq!(
            result.column(0).as_ref(),
            &Int32Array::from(vec![Some(11), None])
        );
        assert_eq!(result.column(1).as_ref(), &Int8Array::from(vec![0, 3]));
    }

    #[test]
    fn filtered_and_empty_results_keep_declared_fields() {
        for len in [0, 3] {
            let rows = StructArray::new_null(
                vec![Field::new("internal", DataType::Binary, true)].into(),
                len,
            );
            let result = row_udf_output(&rows, &["bytes".to_owned()], None);
            assert_eq!(result.num_rows(), 0);
            assert_eq!(
                result.schema().field(0),
                &Field::new("bytes", DataType::Binary, true)
            );
        }
    }

    #[test]
    fn zero_column_projections_preserve_selected_row_count() {
        for validity in [
            vec![true, true, true],
            vec![true, false, true],
            vec![false; 3],
            vec![],
        ] {
            let expected = validity.iter().filter(|&&valid| valid).count();
            let rows =
                StructArray::new_empty_fields(validity.len(), Some(NullBuffer::from(validity)));
            let result = row_udf_output(&rows, &[], None);
            assert_eq!(result.num_columns(), 0);
            assert_eq!(result.num_rows(), expected);
        }
    }
}

/// Compiles an encoded Calc (optional condition + projection trees) into a reusable handle, released
/// with `closeCalcExpression`.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createCalcExpressionHandle<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    kinds: JIntArray<'local>,
    payload: JIntArray<'local>,
    child_counts: JIntArray<'local>,
    longs: JLongArray<'local>,
    doubles: JDoubleArray<'local>,
    strings: JObjectArray<'local>,
    projection_roots: JIntArray<'local>,
    condition_root: jint,
    output_names: JObjectArray<'local>,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        capture_jvm(&env); // so a JvmUdf node in this Calc can upcall the JVM bridge at evaluation time
        let output_names = read_strings(&mut env, &output_names)
            .into_iter()
            .map(|s| s.expect("output name"))
            .collect();
        let expression = read_calc_expression(
            &mut env,
            &kinds,
            &payload,
            &child_counts,
            &longs,
            &doubles,
            &strings,
            &projection_roots,
            condition_root,
            output_names,
        );
        into_handle(expression)
    })
}

#[allow(clippy::too_many_arguments)]
fn read_calc_expression<'local>(
    env: &mut JNIEnv<'local>,
    kinds: &JIntArray<'local>,
    payload: &JIntArray<'local>,
    child_counts: &JIntArray<'local>,
    longs: &JLongArray<'local>,
    doubles: &JDoubleArray<'local>,
    strings: &JObjectArray<'local>,
    projection_roots: &JIntArray<'local>,
    condition_root: jint,
    output_names: Vec<String>,
) -> CalcExpression {
    CalcExpression {
        kinds: read_int_array(env, kinds),
        payload: read_int_array(env, payload),
        child_counts: read_int_array(env, child_counts),
        longs: read_longs(env, longs),
        doubles: read_doubles(env, doubles),
        strings: read_strings(env, strings),
        projection_roots: read_int_array(env, projection_roots)
            .into_iter()
            .map(|r| r as usize)
            .collect(),
        condition_root: condition_root as i64,
        output_names,
        compiled: None,
    }
}

/// The Arrow schema an encoded Calc would produce over `input`, without evaluating it: one field per
/// projection, typed by compiling the tree the way the operator will. A tree DataFusion cannot
/// compile, or a condition that is not boolean, is reported instead — either would otherwise fail
/// the task on its first batch.
pub(crate) fn infer_calc_output_schema(
    input: &SchemaRef,
    expression: &CalcExpression,
) -> Result<Schema, String> {
    let infer = |root: usize| {
        infer_expr_type(
            input,
            &expression.kinds,
            &expression.payload,
            &expression.child_counts,
            &expression.longs,
            &expression.doubles,
            &expression.strings,
            root,
        )
    };
    if expression.condition_root >= 0 {
        match infer(expression.condition_root as usize) {
            Err(e) => return Err(format!("condition does not compile natively: {e}")),
            Ok(DataType::Boolean) => {}
            Ok(other) => {
                return Err(format!(
                    "condition evaluates natively as {other} rather than Boolean"
                ))
            }
        }
    }
    if expression.is_row_udf() {
        return match infer(expression.projection_roots[0]) {
            Ok(DataType::Struct(fields)) if fields.len() == expression.output_names.len() => {
                Ok(Schema::new(
                    fields
                        .iter()
                        .zip(&expression.output_names)
                        .map(|(field, name)| field.as_ref().clone().with_name(name))
                        .collect::<Vec<_>>(),
                ))
            }
            Ok(other) => Err(format!("row UDF has an unexpected output type: {other}")),
            Err(error) => Err(format!("row UDF does not compile natively: {error}")),
        };
    }
    let fields = expression
        .projection_roots
        .iter()
        .zip(&expression.output_names)
        .map(|(root, name)| match infer(*root) {
            Ok(data_type) => Ok(Field::new(name, data_type, true)),
            Err(e) => Err(format!(
                "projection `{name}` does not compile natively: {e}"
            )),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Schema::new(fields))
}

/// Plan-time view of an encoded Calc's output; see [`infer_calc_output_schema`]. The input schema
/// arrives, and the inferred schema leaves, through the C Data Interface (schemas only, no data).
/// Returns null once the output schema is written, else the reason no schema could be inferred.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_inferCalcOutputSchema<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    kinds: JIntArray<'local>,
    payload: JIntArray<'local>,
    child_counts: JIntArray<'local>,
    longs: JLongArray<'local>,
    doubles: JDoubleArray<'local>,
    strings: JObjectArray<'local>,
    projection_roots: JIntArray<'local>,
    condition_root: jint,
    output_names: JObjectArray<'local>,
    input_schema_address: jlong,
    output_schema_address: jlong,
) -> jstring {
    crate::bridge::jni_guard(env, move |env| {
        let input = import_schema(input_schema_address);
        let output_names = read_strings(env, &output_names)
            .into_iter()
            .map(|s| s.expect("output name"))
            .collect();
        let expression = read_calc_expression(
            env,
            &kinds,
            &payload,
            &child_counts,
            &longs,
            &doubles,
            &strings,
            &projection_roots,
            condition_root,
            output_names,
        );
        match infer_calc_output_schema(&input, &expression) {
            Ok(schema) => {
                export_schema(&schema, output_schema_address);
                std::ptr::null_mut()
            }
            Err(reason) => env
                .new_string(reason)
                .expect("inference failure string")
                .into_raw(),
        }
    })
}

/// Runs a batch from the JVM through a compiled Calc handle, exporting the projected output batch.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_calcExpression<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    Java_tech_streamfusion_Native_calcExpressionAtWatermark(
        env,
        _class,
        handle,
        in_array_address,
        in_schema_address,
        out_array_address,
        out_schema_address,
        i64::MIN,
    );
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_calcExpressionAtWatermark<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
    watermark: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let expression = unsafe { &mut *(handle as *mut CalcExpression) };
        let batch = import_record_batch(in_array_address, in_schema_address);
        let result =
            crate::flink_functions::clock::with_watermark(watermark, || expression.evaluate(batch));
        export_record_batch(result, out_array_address, out_schema_address);
    })
}

/// Classifies byte-backed columns without changing any Arrow buffers or evaluating expressions.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_invalidUtf8Rows<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    columns: JIntArray<'local>,
) -> jni::sys::jintArray {
    crate::bridge::jni_guard(env, move |env| {
        let batch = import_record_batch(in_array_address, in_schema_address);
        let mut invalid = vec![false; batch.num_rows()];
        for column in read_int_array(&env, &columns) {
            let input = datafusion::common::cast::as_binary_array(batch.column(column as usize))
                .expect_flink("UTF-8 validation requires byte-backed strings");
            crate::flink_functions::byte_string_text::mark_invalid_utf8(input, &mut invalid);
        }
        let invalid: Vec<i32> = invalid
            .into_iter()
            .enumerate()
            .filter_map(|(row, invalid)| invalid.then_some(row as i32))
            .collect();
        if invalid.is_empty() {
            return std::ptr::null_mut();
        }
        let result = env
            .new_int_array(invalid.len() as i32)
            .expect("allocate invalid rows");
        env.set_int_array_region(&result, 0, &invalid)
            .expect("write invalid rows");
        result.into_raw()
    })
}

/// Runs a later batch through a Calc after the first call established its immutable input schema.
/// Only the ArrowArray crosses the boundary; the compiled handle supplies the cached struct type.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_calcExpressionArray<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    Java_tech_streamfusion_Native_calcExpressionArrayAtWatermark(
        env,
        _class,
        handle,
        in_array_address,
        out_array_address,
        out_schema_address,
        i64::MIN,
    );
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_calcExpressionArrayAtWatermark<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
    watermark: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let expression = unsafe { &mut *(handle as *mut CalcExpression) };
        let schema = expression
            .compiled
            .as_ref()
            .expect("Calc schema must be established by the first batch")
            .input_schema
            .clone();
        let batch = import_record_batch_with_schema(in_array_address, &schema);
        let result =
            crate::flink_functions::clock::with_watermark(watermark, || expression.evaluate(batch));
        export_record_batch(result, out_array_address, out_schema_address);
    })
}

/// Runs a later batch when the consumer already holds the immutable output schema.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_calcExpressionWithCachedSchemasAtWatermark<
    'local,
>(
    env: JNIEnv<'local>,
    class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    out_array_address: jlong,
    watermark: jlong,
) {
    Java_tech_streamfusion_Native_calcExpressionArrayAtWatermark(
        env,
        class,
        handle,
        in_array_address,
        out_array_address,
        0,
        watermark,
    );
}

/// Releases a compiled Calc handle and its native state.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeCalcExpression<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<CalcExpression>(handle));
    })
}
