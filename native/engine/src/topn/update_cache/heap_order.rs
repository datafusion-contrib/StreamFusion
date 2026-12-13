use super::{ByteKey, GlobalRef, UpdatableRow};
use datafusion::common::DataFusionError;
use jni::objects::{JIntArray, JValue};
use jni::JNIEnv;

pub(in crate::topn) struct KeyEdit {
    pub(in crate::topn) key: ByteKey,
    pub(in crate::topn) insert: bool,
}

impl KeyEdit {
    pub(in crate::topn) fn bytes(&self) -> usize {
        self.key.len() + std::mem::size_of::<Self>()
    }
}

pub(super) struct HeapOrder(pub(super) GlobalRef);

impl HeapOrder {
    pub(super) fn restore(
        &self,
        token: i64,
        partition: &ByteKey,
        rows: &[&UpdatableRow],
        now: i64,
    ) -> Result<Vec<usize>, DataFusionError> {
        self.with_keys(
            token,
            partition,
            rows.iter().map(|row| (&row.row_key, true)),
            |env, args| {
                let ages = env.new_long_array(rows.len() as i32)?;
                let stamps: Vec<_> = rows.iter().map(|row| row.ts_ms).collect();
                env.set_long_array_region(&ages, 0, &stamps)?;
                let mut args = args.to_vec();
                args.extend([JValue::Long(now), JValue::Object(&ages)]);
                let result = JIntArray::from(
                    env.call_method(self.0.as_obj(), "restore", "(J[B[B[IJ[J)[I", &args)?
                        .l()?,
                );
                let mut order = vec![0; env.get_array_length(&result)? as usize];
                env.get_int_array_region(&result, 0, &mut order)?;
                Ok(order.into_iter().map(|index| index as usize).collect())
            },
        )
    }

    pub(super) fn save<'a>(
        &self,
        token: i64,
        partition: &ByteKey,
        edits: &'a [KeyEdit],
        dirty: impl Iterator<Item = &'a ByteKey>,
        stamp: i64,
        retire: bool,
    ) -> Result<(), DataFusionError> {
        self.with_keys(
            token,
            partition,
            edits
                .iter()
                .map(|edit| (&edit.key, edit.insert))
                .chain(dirty.map(|key| (key, true))),
            |env, args| {
                let mut args = args.to_vec();
                args.extend([
                    JValue::Int(edits.len() as i32),
                    JValue::Long(stamp),
                    JValue::Bool(u8::from(retire)),
                ]);
                env.call_method(self.0.as_obj(), "save", "(J[B[B[IIJZ)V", &args)?;
                Ok(())
            },
        )
    }

    fn with_keys<'a, T>(
        &self,
        token: i64,
        partition: &ByteKey,
        keys: impl Iterator<Item = (&'a ByteKey, bool)>,
        call: impl FnOnce(&mut JNIEnv<'_>, &[JValue<'_, '_>]) -> jni::errors::Result<T>,
    ) -> Result<T, DataFusionError> {
        let mut bytes = Vec::new();
        let mut ends = Vec::new();
        for (key, insert) in keys {
            bytes.extend_from_slice(&key.0);
            let end = i32::try_from(bytes.len()).map_err(|_| {
                DataFusionError::Execution("Top-N row keys exceed JNI array limits".into())
            })?;
            ends.push(if insert { end } else { -end });
        }
        self.run(|env| {
            let jpartition = env.byte_array_from_slice(&partition.0)?;
            let jkeys = env.byte_array_from_slice(&bytes)?;
            let jends = env.new_int_array(ends.len() as i32)?;
            env.set_int_array_region(&jends, 0, &ends)?;
            call(
                env,
                &[
                    JValue::Long(token),
                    JValue::Object(&jpartition),
                    JValue::Object(&jkeys),
                    JValue::Object(&jends),
                ],
            )
        })
    }

    fn run<T>(
        &self,
        invoke: impl FnOnce(&mut JNIEnv<'_>) -> jni::errors::Result<T>,
    ) -> Result<T, DataFusionError> {
        let vm = streamfusion_bridge::JVM.get().ok_or_else(|| {
            DataFusionError::Execution("Top-N heap row-key order requires a Flink JVM".into())
        })?;
        let error = |err: jni::errors::Error| {
            DataFusionError::Execution(format!("Top-N heap row-key order: {err}"))
        };
        let mut env = vm.attach_current_thread().map_err(error)?;
        env.with_local_frame(12, |env| {
            let result = invoke(env);
            if result.is_err() && env.exception_check()? {
                let throwable = env.exception_occurred()?;
                env.exception_clear()?;
                let reference = env.new_global_ref(throwable)?;
                std::panic::resume_unwind(Box::new(crate::bridge::JavaException(reference)));
            }
            result
        })
        .map_err(error)
    }
}
