use crate::*;
use arrow::array::{Int32Builder, UInt32Array, UInt32Builder};
use arrow::datatypes::SchemaRef;

type TableBatch = fn(&[ArrayRef]) -> Result<(UInt32Array, Vec<ArrayRef>), DataFusionError>;

pub(super) struct TableKernel {
    id: &'static str,
    arguments: &'static [&'static str],
    results: &'static [&'static str],
    execute: TableBatch,
}

const TABLES: &[TableKernel] = &[TableKernel {
    id: "streamfusion.examples.fanout-int.v1",
    arguments: &["INTEGER"],
    results: &["INTEGER"],
    execute: fanout,
}];

impl TableKernel {
    pub(super) fn resolve(id: &str) -> Option<&'static Self> {
        TABLES.iter().find(|kernel| kernel.id == id)
    }

    pub(super) fn supports(&self, args: &[&str], results: &[&str]) -> bool {
        self.arguments == args && self.results == results
    }
}

fn fanout(args: &[ArrayRef]) -> Result<(UInt32Array, Vec<ArrayRef>), DataFusionError> {
    let input = arrow::array::cast::as_primitive_array::<Int32Type>(&args[0]);
    let mut parents = UInt32Builder::new();
    let mut values = Int32Builder::new();
    for (row, value) in input.iter().enumerate() {
        if let Some(value) = value.filter(|&value| value > 0) {
            parents.append_value(row as u32);
            parents.append_value(row as u32);
            values.append_value(value);
            values.append_value(value.wrapping_mul(2));
        }
    }
    Ok((parents.finish(), vec![Arc::new(values.finish())]))
}

struct TablePlan {
    kernel: &'static TableKernel,
    args: Vec<usize>,
    projection: Vec<usize>,
    output: SchemaRef,
    left: bool,
}

impl TablePlan {
    fn evaluate(&self, batch: &RecordBatch) -> Result<RecordBatch, DataFusionError> {
        let args: Vec<_> = self
            .args
            .iter()
            .map(|&index| batch.column(index).clone())
            .collect();
        let (parents, results) = (self.kernel.execute)(&args)?;
        if parents.null_count() != 0
            || results.len() != self.kernel.results.len()
            || results.iter().any(|column| column.len() != parents.len())
        {
            return Err(DataFusionError::Execution(
                "invalid Rust table UDF result".into(),
            ));
        }
        let mut parent_indices = UInt32Builder::new();
        let mut result_indices = UInt32Builder::new();
        let mut emitted = 0;
        for row in 0..batch.num_rows() as u32 {
            let start = emitted;
            while emitted < parents.len() && parents.value(emitted) == row {
                parent_indices.append_value(row);
                result_indices.append_value(emitted as u32);
                emitted += 1;
            }
            if self.left && emitted == start {
                parent_indices.append_value(row);
                result_indices.append_null();
            }
        }
        if emitted != parents.len() {
            return Err(DataFusionError::Execution(
                "invalid Rust table UDF parent indices".into(),
            ));
        }
        let parent_indices = parent_indices.finish();
        let result_indices = result_indices.finish();
        let arity = data_arity(batch);
        let mut output = self
            .projection
            .iter()
            .map(|&column| {
                if column < arity {
                    take(batch.column(column), &parent_indices, None)
                } else {
                    take(&results[column - arity], &result_indices, None)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        output.push(match row_kind_column(batch) {
            Some(kinds) => take(kinds, &parent_indices, None)?,
            None => Arc::new(Int8Array::from_value(0, parent_indices.len())),
        });
        Ok(RecordBatch::try_new(self.output.clone(), output)?)
    }
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createRustTableFunction<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    id: JString<'local>,
    args: JIntArray<'local>,
    projection: JIntArray<'local>,
    schema: jlong,
    left: jboolean,
) -> jlong {
    jni_guard(env, move |mut env| {
        let id: String = env.get_string(&id).expect("Rust table UDF ID").into();
        let Some(kernel) = TableKernel::resolve(&id) else {
            return boxed_or_throw::<TablePlan>(
                &mut env,
                Err(DataFusionError::Execution(format!(
                    "Rust table UDF {id} is unavailable"
                ))),
            );
        };
        into_handle(TablePlan {
            kernel,
            args: read_columns(&env, &args),
            projection: read_columns(&env, &projection),
            output: import_schema(schema),
            left: left != 0,
        })
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_pushRustTableFunction<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    input_array: jlong,
    input_schema: jlong,
    output_array: jlong,
    output_schema: jlong,
) {
    jni_guard(env, move |mut env| {
        let plan = unsafe { &*(handle as *const TablePlan) };
        let input = import_record_batch(input_array, input_schema);
        match plan.evaluate(&input) {
            Ok(result) => export_record_batch(result, output_array, output_schema),
            Err(error) => {
                env.throw_new("java/lang/IllegalStateException", error.to_string())
                    .expect("throw Rust table UDF failure");
            }
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeRustTableFunction(
    env: JNIEnv<'_>,
    _class: JClass<'_>,
    handle: jlong,
) {
    jni_guard(env, move |_| unsafe {
        drop(from_handle::<TablePlan>(handle))
    })
}
