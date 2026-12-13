use crate::*;
pub(crate) use streamfusion_bridge::bridge::*;

/// The receiver imports synchronously; its Arrow buffers may outlive these borrowed C structs.
pub(crate) fn emit_record_batch(
    env: &mut JNIEnv,
    receiver: &jni::objects::JObject,
    batch: RecordBatch,
) -> Result<(), DataFusionError> {
    crate::state::canonical_context::check_cancelled()?;
    if batch.num_rows() == 0 {
        return Ok(());
    }
    let mut array = FFI_ArrowArray::empty();
    let mut schema = FFI_ArrowSchema::empty();
    let array_address = &mut array as *mut FFI_ArrowArray as jlong;
    let schema_address = &mut schema as *mut FFI_ArrowSchema as jlong;
    export_record_batch(batch, array_address, schema_address);
    if let Err(error) = env.call_method(
        receiver,
        "accept",
        "(JJ)V",
        &[
            jni::objects::JValue::Long(array_address),
            jni::objects::JValue::Long(schema_address),
        ],
    ) {
        if env.exception_check().unwrap_or(false) {
            let throwable = env.exception_occurred().expect("capture output exception");
            env.exception_clear()
                .expect("clear output exception before Arrow release");
            let throwable = env
                .new_global_ref(throwable)
                .expect("retain output exception");
            std::panic::resume_unwind(Box::new(JavaException(throwable)));
        }
        return Err(DataFusionError::Execution(format!(
            "emit join batch: {error}"
        )));
    }
    Ok(())
}
/// Panics behind the guard so the containment itself is testable from Java. Without an entrypoint
/// that deliberately fails, the only way to tell a contained panic from a process abort is to crash
/// a real job.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_panicForTest<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) {
    jni_guard(env, move |_env| {
        panic!("deliberate panic from panicForTest");
    })
}

/// The native data plane runs stateful operators as asynchronous plans, so the work is driven on a
/// shared multi-threaded runtime that outlives any single call rather than spun up per batch.
pub(crate) fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to build the native runtime")
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_version<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jstring {
    version_probe(env)
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_armMathWorker(
    _env: JNIEnv<'_>,
    _class: JClass<'_>,
) -> jboolean {
    cfg!(all(
        target_arch = "aarch64",
        any(target_os = "linux", target_os = "macos")
    )) as jboolean
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_linuxX64HalfPowerWorker(
    _env: JNIEnv<'_>,
    _class: JClass<'_>,
) -> jboolean {
    cfg!(all(target_arch = "x86_64", target_os = "linux")) as jboolean
}

/// The engine's live-handle breakdown, e.g. `SessionAggregator=1,GroupAggregator=2` — empty once every
/// engine handle has been closed. The test harness also queries each loaded extension, so a
/// missing close call fails the test naming the leaking type instead of slowly growing RSS.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_liveNativeHandles<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jstring {
    live_handles_probe(env)
}

/// Generates a per-type JNI getter for an operator's tracked native state footprint in bytes (zero
/// when unaccounted). Must be called on the task thread between batches — handles are not
/// thread-safe — so the Java side samples it per batch into an atomic its metrics thread reads.
macro_rules! state_bytes_getter {
    ($fn_name:ident, $ty:ty) => {
        #[no_mangle]
        pub extern "system" fn $fn_name<'local>(
            _env: JNIEnv<'local>,
            _class: JClass<'local>,
            handle: jlong,
        ) -> jlong {
            let operator = unsafe { &*(handle as *const $ty) };
            operator.memory.state_bytes() as jlong
        }
    };
}
pub(crate) use state_bytes_getter;

/// Drives a trivial asynchronous computation to completion on the shared runtime, proving the
/// blocking pull bridge a JVM thread will use to await native plan execution.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_blockingAnswer<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| runtime().block_on(async { 42 }))
}

/// Imports a single Arrow array exported by the JVM through the C Data Interface and returns the
/// sum of its values, proving the columnar buffers cross the boundary zero-copy and intact.
///
/// Takes ownership of the producer-allocated C structs by swapping in released placeholders, so the
/// release callbacks fire exactly once when the imported data and schema drop here.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_sumInt<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    array_address: jlong,
    schema_address: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let ffi_array = unsafe {
            std::ptr::replace(
                array_address as *mut FFI_ArrowArray,
                FFI_ArrowArray::empty(),
            )
        };
        let ffi_schema = unsafe {
            std::ptr::replace(
                schema_address as *mut FFI_ArrowSchema,
                FFI_ArrowSchema::empty(),
            )
        };

        let data = unsafe { import_array_data(ffi_array, &ffi_schema) }
            .expect("failed to import Arrow array");

        let array = make_array(data);
        let ints = array
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("expected an int32 array");
        ints.iter().flatten().map(i64::from).sum()
    })
}

/// Imports an int32 column from the JVM, rebuilds it into native-owned buffers, and exports the
/// result back through the C Data Interface into consumer-allocated C structs.
///
/// The rebuilt array owns its buffers, so the inbound import is released when this call returns
/// while the outbound array stays alive until the JVM imports and releases it. This is the shape a
/// real operator takes: read an input batch, produce a new one.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_roundTrip<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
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

        let data = unsafe { import_array_data(ffi_array, &ffi_schema) }
            .expect("failed to import Arrow array");

        let array = make_array(data);
        let ints = array
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("expected an int32 array");
        let rebuilt = ints.iter().collect::<Int32Array>().to_data();

        let out_array = FFI_ArrowArray::new(&rebuilt);
        let out_schema =
            FFI_ArrowSchema::try_from(rebuilt.data_type()).expect("failed to export Arrow schema");
        unsafe {
            std::ptr::write(out_array_address as *mut FFI_ArrowArray, out_array);
            std::ptr::write(out_schema_address as *mut FFI_ArrowSchema, out_schema);
        }
    })
}

/// Runs the first stateless operator over a batch from the JVM: a projection that doubles a single
/// int32 column, evaluated through DataFusion's expression engine exactly as Arroyo drives one
/// (evaluate the physical expression against the batch, then realize the column).
///
/// The fixed `column * 2` expression stands in until the planner feeds real expressions; the point
/// is that genuine engine logic now executes over JVM-owned columnar data and produces a batch back
/// across the same boundary.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_doubleColumn<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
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

        let data = unsafe { import_array_data(ffi_array, &ffi_schema) }
            .expect("failed to import Arrow array");
        let batch = RecordBatch::try_new(schema.clone(), vec![make_array(data)])
            .expect("failed to build batch");

        let column = col(schema.field(0).name(), &schema).expect("failed to resolve column");
        let expr =
            binary(column, Operator::Multiply, lit(2i32), &schema).expect("failed to build expr");
        let projected = expr
            .evaluate(&batch)
            .expect("failed to evaluate projection")
            .into_array(batch.num_rows())
            .expect("failed to realize projected column");

        let out_data = projected.to_data();
        let out_array = FFI_ArrowArray::new(&out_data);
        let out_schema =
            FFI_ArrowSchema::try_from(out_data.data_type()).expect("failed to export Arrow schema");
        unsafe {
            std::ptr::write(out_array_address as *mut FFI_ArrowArray, out_array);
            std::ptr::write(out_schema_address as *mut FFI_ArrowSchema, out_schema);
        }
    })
}

/// Imports a whole multi-column batch from the JVM and exports it back. A batch crosses the
/// boundary as a single struct, so importing it yields one struct array that unwraps into a record
/// batch and re-wraps on the way out. This is the columnar shape operators that read several
/// columns at once need, beyond the single-column path.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_echoBatch<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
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

        let data = unsafe { import_array_data(ffi_array, &ffi_schema) }
            .expect("failed to import Arrow batch");
        let batch = RecordBatch::from(StructArray::from(data));

        let out_data = StructArray::from(batch).to_data();
        let out_array = FFI_ArrowArray::new(&out_data);
        let out_schema =
            FFI_ArrowSchema::try_from(out_data.data_type()).expect("failed to export Arrow schema");
        unsafe {
            std::ptr::write(out_array_address as *mut FFI_ArrowArray, out_array);
            std::ptr::write(out_schema_address as *mut FFI_ArrowSchema, out_schema);
        }
    })
}

/// Boxes a built operator into an opaque handle, or raises the memory-limit exception and returns
/// a null handle when its budget was already exceeded (a restore larger than the budget).
pub(crate) fn boxed_or_throw<T>(env: &mut JNIEnv, operator: Result<T, DataFusionError>) -> jlong {
    match operator {
        Ok(operator) => into_handle(operator),
        Err(e) => {
            throw_memory_limit(env, &e.to_string());
            0
        }
    }
}
