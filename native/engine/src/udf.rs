use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, Int32Builder};
use arrow::datatypes::{DataType, Int32Type};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs};

type ScalarBatch = fn(&[ArrayRef], usize) -> Result<ArrayRef>;

#[derive(Debug)]
pub(crate) struct ScalarKernel {
    id: &'static str,
    arguments: &'static [DataType],
    result: DataType,
    execute: ScalarBatch,
}

const SCALARS: &[ScalarKernel] = &[
    ScalarKernel {
        id: "streamfusion.examples.toggle-int.v1",
        arguments: &[DataType::Int32],
        result: DataType::Int32,
        execute: toggle,
    },
    ScalarKernel {
        id: "streamfusion.examples.add-int.v1",
        arguments: &[DataType::Int32, DataType::Int32],
        result: DataType::Int32,
        execute: add,
    },
];

impl PartialEq for ScalarKernel {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for ScalarKernel {}

impl Hash for ScalarKernel {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl ScalarKernel {
    pub(crate) fn resolve(id: &str) -> Option<&'static Self> {
        SCALARS.iter().find(|kernel| kernel.id == id)
    }

    pub(crate) fn evaluate(
        &self,
        args: &ScalarFunctionArgs,
        result_type: &DataType,
    ) -> Result<Option<ColumnarValue>> {
        if &self.result != result_type
            || self.arguments.len() != args.args.len()
            || !args
                .args
                .iter()
                .zip(self.arguments)
                .all(|(value, data_type)| &value.data_type() == data_type)
        {
            return Ok(None);
        }
        let arguments = args
            .args
            .iter()
            .map(|arg| arg.to_array(args.number_rows))
            .collect::<Result<Vec<_>>>()?;
        let result = (self.execute)(&arguments, args.number_rows)?;
        if result.len() != args.number_rows || result.data_type() != &self.result {
            return Err(DataFusionError::Execution(format!(
                "Rust UDF {} returned an unexpected row count or type",
                self.id
            )));
        }
        Ok(Some(ColumnarValue::Array(result)))
    }
}

fn toggle(arguments: &[ArrayRef], _rows: usize) -> Result<ArrayRef> {
    let input: &Int32Array = arrow::array::cast::as_primitive_array::<Int32Type>(&arguments[0]);
    Ok(Arc::new(input.unary::<_, Int32Type>(|value| value ^ 1)))
}

fn add(arguments: &[ArrayRef], rows: usize) -> Result<ArrayRef> {
    let left: &Int32Array = arrow::array::cast::as_primitive_array::<Int32Type>(&arguments[0]);
    let right: &Int32Array = arrow::array::cast::as_primitive_array::<Int32Type>(&arguments[1]);
    let mut output = Int32Builder::with_capacity(rows);
    for (left, right) in left.iter().zip(right.iter()) {
        match (left, right) {
            (Some(left), Some(right)) => output.append_value(left.wrapping_add(right)),
            _ => output.append_null(),
        }
    }
    Ok(Arc::new(output.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_propagates_nulls_and_wraps_overflow() {
        let left: ArrayRef = Arc::new(Int32Array::from(vec![Some(7), Some(i32::MAX), None]));
        let right: ArrayRef = Arc::new(Int32Array::from(vec![Some(2), Some(1), Some(9)]));
        let result = add(&[left, right], 3).unwrap();
        let result = result.as_any().downcast_ref::<Int32Array>().unwrap();

        assert_eq!(
            result.iter().collect::<Vec<_>>(),
            vec![Some(9), Some(i32::MIN), None]
        );
    }
}

mod keyed;
mod table;

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_supportsRustUdf<'local>(
    env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
    id: jni::objects::JString<'local>,
    kind: jni::sys::jint,
    arguments: jni::objects::JObjectArray<'local>,
    results: jni::objects::JObjectArray<'local>,
) -> jni::sys::jboolean {
    crate::bridge::jni_guard(env, move |mut env| {
        let id: String = env.get_string(&id).expect("Rust UDF ID").into();
        let arguments = crate::bridge::read_strings(&mut env, &arguments);
        let results = crate::bridge::read_strings(&mut env, &results);
        let arguments: Vec<_> = arguments
            .iter()
            .map(|value| value.as_deref().unwrap_or(""))
            .collect();
        let results: Vec<_> = results
            .iter()
            .map(|value| value.as_deref().unwrap_or(""))
            .collect();
        let supported = match kind {
            1 => table::TableKernel::resolve(&id)
                .is_some_and(|kernel| kernel.supports(&arguments, &results)),
            2 | 3 => keyed::KeyedKernel::supported(kind, &id, &arguments, &results),
            _ => false,
        };
        supported.into()
    })
}
