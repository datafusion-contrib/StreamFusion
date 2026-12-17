use arrow::array::{make_array, Array, Int32Array};
use arrow::error::ArrowError;
use arrow::ffi::{from_ffi, to_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use jni::objects::JClass;
use jni::sys::jlong;
use jni::JNIEnv;
use std::ptr;

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_examples_RustArrowScalar_toggle(
    mut env: JNIEnv,
    _: JClass,
    input_array: jlong,
    input_schema: jlong,
    output_array: jlong,
    output_schema: jlong,
) {
    let evaluate = || -> Result<(), ArrowError> {
        // The Java caller transfers ownership of both input descriptors.
        let input_array =
            unsafe { ptr::replace(input_array as *mut FFI_ArrowArray, FFI_ArrowArray::empty()) };
        let input_schema = unsafe {
            ptr::replace(
                input_schema as *mut FFI_ArrowSchema,
                FFI_ArrowSchema::empty(),
            )
        };
        let input = make_array(unsafe { from_ffi(input_array, &input_schema)? });
        let input = input
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| ArrowError::InvalidArgumentError("expected an INT argument".into()))?;
        let output = Int32Array::from_iter(input.iter().map(|value| value.map(|value| value ^ 1)));
        let (array, schema) = to_ffi(&output.to_data())?;
        // Java imports these exported descriptors and owns their release callbacks.
        unsafe {
            ptr::write(output_array as *mut FFI_ArrowArray, array);
            ptr::write(output_schema as *mut FFI_ArrowSchema, schema);
        }
        Ok(())
    };
    if let Err(failure) = evaluate() {
        let _ = env.throw_new("java/lang/IllegalArgumentException", failure.to_string());
    }
}
