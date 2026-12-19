use std::collections::{BTreeMap, BTreeSet};

use arrow::array::{Int32Array, Int64Array, Int8Array, TimestampMillisecondArray};
use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};
use streamfusion_bridge::timestamp::{
    timestamp_array, with_timezone, TimestampColumn, TimestampValue,
};

use crate::*;

type PartitionKey = (i32, Option<i32>);
type Timer = (i64, PartitionKey, String);

type KeyedRow = fn(Option<i32>, Option<i64>, bool, &mut KeyContext<'_>, &mut Output);
type KeyedTimer = fn(&str, i64, &mut KeyContext<'_>, &mut Output);

pub(super) struct KeyedKernel {
    id: &'static str,
    kind: i32,
    arguments: &'static [&'static str],
    on_row: KeyedRow,
    on_timer: Option<KeyedTimer>,
}

const KEYED: &[KeyedKernel] = &[
    KeyedKernel {
        id: "streamfusion.examples.sum-int.v1",
        kind: 2,
        arguments: &["INTEGER"],
        on_row: sum,
        on_timer: None,
    },
    KeyedKernel {
        id: "streamfusion.examples.running-total.v1",
        kind: 3,
        arguments: &["INTEGER", "INTEGER"],
        on_row: running_total,
        on_timer: None,
    },
    KeyedKernel {
        id: "streamfusion.examples.timer-total.v1",
        kind: 3,
        arguments: &["INTEGER", "INTEGER", "TIMESTAMP_WITHOUT_TIME_ZONE"],
        on_row: timer_total,
        on_timer: Some(emit_total),
    },
    KeyedKernel {
        id: "streamfusion.examples.timer-total.v1",
        kind: 3,
        arguments: &["INTEGER", "INTEGER", "TIMESTAMP_WITH_LOCAL_TIME_ZONE"],
        on_row: timer_total,
        on_timer: Some(emit_total),
    },
];

impl KeyedKernel {
    pub(super) fn resolve(kind: i32, id: &str) -> Option<&'static Self> {
        KEYED
            .iter()
            .find(|kernel| kernel.kind == kind && kernel.id == id)
    }

    pub(super) fn supported(kind: i32, id: &str, args: &[&str], results: &[&str]) -> bool {
        results == ["BIGINT"]
            && KEYED
                .iter()
                .any(|kernel| kernel.kind == kind && kernel.id == id && kernel.arguments == args)
    }
}

fn total(state: &KeyContext<'_>) -> Option<i64> {
    let bytes: [u8; 8] = state.state("total")?.try_into().ok()?;
    Some(i64::from_le_bytes(bytes))
}

fn set_total(state: &mut KeyContext<'_>, value: Option<i64>) {
    match value {
        Some(value) => state.write_state("total", &value.to_le_bytes()),
        None => state.write_state("total", &[]),
    }
}

fn sum(
    value: Option<i32>,
    _time: Option<i64>,
    update_before: bool,
    state: &mut KeyContext<'_>,
    output: &mut Output,
) {
    let seen = state.state("total").is_some();
    let old = total(state);
    let new = value.map_or(old, |value| {
        Some(old.unwrap_or_default().wrapping_add(i64::from(value)))
    });
    set_total(state, new);
    if !seen {
        output.emit(state.key.1, new, None, 0);
    } else if new != old {
        if update_before {
            output.emit(state.key.1, old, None, 1);
        }
        output.emit(state.key.1, new, None, 2);
    }
}

fn running_total(
    value: Option<i32>,
    time: Option<i64>,
    _update_before: bool,
    state: &mut KeyContext<'_>,
    output: &mut Output,
) {
    let new = total(state)
        .unwrap_or_default()
        .wrapping_add(i64::from(value.unwrap_or_default()));
    set_total(state, Some(new));
    output.emit(state.key.1, Some(new), time, 0);
}

fn timer_total(
    value: Option<i32>,
    time: Option<i64>,
    _update_before: bool,
    state: &mut KeyContext<'_>,
    _output: &mut Output,
) {
    let new = total(state)
        .unwrap_or_default()
        .wrapping_add(i64::from(value.unwrap_or_default()));
    set_total(state, Some(new));
    if let Some(time) = time.and_then(|time| time.checked_add(10)) {
        state.register_timer("emit", time);
    }
}

fn emit_total(name: &str, time: i64, state: &mut KeyContext<'_>, output: &mut Output) {
    if name == "emit" {
        output.emit(state.key.1, total(state), Some(time), 0);
        state.clear_state("total");
    }
}

#[derive(Default, Serialize, Deserialize)]
struct KeyState {
    values: BTreeMap<String, Vec<u8>>,
    timers: BTreeMap<String, i64>,
}

impl KeyState {
    fn retained_bytes(&self) -> usize {
        GROUP_ENTRY_OVERHEAD
            + self
                .values
                .iter()
                .map(|(name, bytes)| name.capacity() + bytes.capacity() + 64)
                .sum::<usize>()
            + self
                .timers
                .keys()
                .map(|name| 2 * name.capacity() + 128)
                .sum::<usize>()
    }

    fn is_empty(&self) -> bool {
        self.values.is_empty() && self.timers.is_empty()
    }
}

struct KeyContext<'a> {
    key: PartitionKey,
    state: &'a mut KeyState,
    timers: &'a mut BTreeSet<Timer>,
    watermark: Option<i64>,
}

impl KeyContext<'_> {
    fn state(&self, name: &str) -> Option<&[u8]> {
        self.state.values.get(name).map(Vec::as_slice)
    }

    fn write_state(&mut self, name: &str, value: &[u8]) {
        if let Some(bytes) = self.state.values.get_mut(name) {
            bytes.clear();
            bytes.extend_from_slice(value);
        } else {
            self.state.values.insert(name.into(), value.into());
        }
    }

    fn clear_state(&mut self, name: &str) {
        self.state.values.remove(name);
    }

    fn register_timer(&mut self, name: &str, time: i64) {
        if self.watermark.is_some_and(|watermark| time <= watermark) {
            return;
        }
        if let Some(previous) = self.state.timers.insert(name.into(), time) {
            self.timers.remove(&(previous, self.key, name.into()));
        }
        self.timers.insert((time, self.key, name.into()));
    }
}

#[derive(Default)]
struct Output {
    keys: Vec<Option<i32>>,
    values: Vec<Option<i64>>,
    times: Vec<Option<i64>>,
    kinds: Vec<i8>,
}

impl Output {
    fn emit(&mut self, key: Option<i32>, value: Option<i64>, time: Option<i64>, kind: i8) {
        self.keys.push(key);
        self.values.push(value);
        self.times.push(time);
        self.kinds.push(kind);
    }

    fn finish(self, schema: SchemaRef) -> Result<RecordBatch, DataFusionError> {
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(self.keys)),
            Arc::new(Int64Array::from(self.values)),
        ];
        if schema.fields().len() == 4 {
            let field = schema.field(2);
            let time: ArrayRef = match field.data_type() {
                DataType::Timestamp(TimeUnit::Millisecond, zone) => Arc::new(
                    TimestampMillisecondArray::from(self.times).with_timezone_opt(zone.clone()),
                ),
                data_type if streamfusion_bridge::timestamp::is_component_timestamp(data_type) => {
                    let array: ArrayRef = Arc::new(timestamp_array(
                        self.times
                            .into_iter()
                            .map(|time| time.map(TimestampValue::from_millis)),
                    ));
                    match streamfusion_bridge::timestamp::timestamp_timezone(data_type) {
                        Some(zone) => with_timezone(&array, zone)?,
                        None => array,
                    }
                }
                _ => {
                    return Err(DataFusionError::Execution(
                        "unsupported Rust UDF rowtime type".into(),
                    ))
                }
            };
            columns.push(time);
        }
        columns.push(Arc::new(Int8Array::from(self.kinds)));
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

// A map in JSON cannot represent a NULL key. Keep its Arrow key separately from serialized state.
#[derive(Serialize, Deserialize)]
struct Snapshot<T, K> {
    version: u32,
    function: T,
    partition: i32,
    watermark: Option<i64>,
    keys: K,
}

struct KeyedPlan {
    id: String,
    kernel: &'static KeyedKernel,
    key: usize,
    value: usize,
    time: Option<usize>,
    output: SchemaRef,
    update_before: bool,
    max_parallelism: usize,
    watermark: Option<i64>,
    keys: BTreeMap<PartitionKey, KeyState>,
    timers: BTreeSet<Timer>,
    memory: OperatorMemory,
}

impl KeyedPlan {
    fn push(&mut self, batch: &RecordBatch) -> Result<RecordBatch, DataFusionError> {
        if row_kind_column(batch).is_some_and(|kinds| kinds.iter().any(|kind| kind != Some(0))) {
            return Err(DataFusionError::Execution(
                "Rust keyed UDF requires INSERT input".into(),
            ));
        }
        let keys = arrow::array::cast::as_primitive_array::<Int32Type>(batch.column(self.key));
        let values = arrow::array::cast::as_primitive_array::<Int32Type>(batch.column(self.value));
        let time = self
            .time
            .map(|index| TimestampColumn::try_new(batch.column(index).as_ref()))
            .transpose()?;
        let key_columns = [self.key];
        let mut encoder = BinaryRowBatchEncoder::new(batch, &key_columns, &[-1]);
        let mut output = Output::default();
        for (row, value) in values.iter().enumerate() {
            let event_time = match &time {
                Some(time) if !time.is_null(row) => Some(time.value(row)?.millis()),
                _ => None,
            };
            if self.time.is_some()
                && (event_time.is_none()
                    || matches!((event_time, self.watermark), (Some(time), Some(watermark)) if time <= watermark))
            {
                continue;
            }
            let partition = flink_key_group(
                hash_bytes_by_words(encoder.encode(row)),
                self.max_parallelism,
            ) as i32;
            let key = (partition, (!keys.is_null(row)).then(|| keys.value(row)));
            let kernel = self.kernel;
            let update_before = self.update_before;
            self.with_key(key, |context| {
                (kernel.on_row)(value, event_time, update_before, context, &mut output)
            });
        }
        self.memory.account()?;
        output.finish(self.output.clone())
    }

    fn advance_watermark(&mut self, watermark: i64) -> Result<RecordBatch, DataFusionError> {
        let mut output = Output::default();
        if self.watermark.is_none_or(|previous| watermark > previous) {
            self.watermark = Some(watermark);
            while self
                .timers
                .first()
                .is_some_and(|(time, _, _)| *time <= watermark)
            {
                let (time, key, name) = self.timers.pop_first().expect("due timer");
                let kernel = self.kernel;
                self.with_key(key, |context| {
                    context.state.timers.remove(&name);
                    if let Some(on_timer) = kernel.on_timer {
                        on_timer(&name, time, context, &mut output);
                    }
                });
            }
        }
        self.memory.account()?;
        output.finish(self.output.clone())
    }

    fn with_key(&mut self, key: PartitionKey, f: impl FnOnce(&mut KeyContext<'_>)) {
        let before = self.keys.get(&key).map_or(0, KeyState::retained_bytes);
        let state = self.keys.entry(key).or_default();
        f(&mut KeyContext {
            key,
            state,
            timers: &mut self.timers,
            watermark: self.watermark,
        });
        let after = if state.is_empty() {
            self.keys.remove(&key);
            0
        } else {
            state.retained_bytes()
        };
        self.memory.record(after as isize - before as isize);
    }

    fn snapshot(&self) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
        let mut partitions = BTreeMap::<_, Vec<_>>::new();
        for (&(partition, key), state) in &self.keys {
            partitions.entry(partition).or_default().push((key, state));
        }
        partitions
            .into_iter()
            .map(|(partition, keys)| {
                let snapshot = Snapshot {
                    version: 1,
                    function: &self.id,
                    partition,
                    watermark: self.watermark,
                    keys,
                };
                serde_json::to_vec(&snapshot)
                    .map(|bytes| (partition, bytes))
                    .map_err(|error| {
                        DataFusionError::Execution(format!("Rust UDF snapshot: {error}"))
                    })
            })
            .collect()
    }

    fn restore(&mut self, bytes: &[u8]) -> Result<(), DataFusionError> {
        let snapshot: Snapshot<String, Vec<(Option<i32>, KeyState)>> =
            serde_json::from_slice(bytes).map_err(|error| {
                DataFusionError::Execution(format!("Rust UDF restore: {error}"))
            })?;
        if snapshot.version != 1
            || snapshot.function != self.id
            || snapshot.partition < 0
            || snapshot.partition as usize >= self.max_parallelism
        {
            return Err(DataFusionError::Execution(
                "incompatible Rust UDF checkpoint".into(),
            ));
        }
        // Flink's active watermark is re-established by upstream inputs after recovery. Use the
        // checkpoint's watermark to validate pending timers, then wait for the replayed watermark.
        for (key, state) in snapshot.keys {
            let key = (snapshot.partition, key);
            for (name, &time) in &state.timers {
                if snapshot
                    .watermark
                    .is_some_and(|watermark| time <= watermark)
                {
                    return Err(DataFusionError::Execution(
                        "expired timer in Rust UDF checkpoint".into(),
                    ));
                }
                self.timers.insert((time, key, name.clone()));
            }
            self.memory.record(state.retained_bytes() as isize);
            if self.keys.insert(key, state).is_some() {
                return Err(DataFusionError::Execution(
                    "duplicate Rust UDF checkpoint key".into(),
                ));
            }
        }
        self.memory.account()
    }
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createRustKeyedFunction<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    id: JString<'local>,
    kind: jint,
    key: jint,
    value: jint,
    time: jint,
    schema: jlong,
    update_before: jboolean,
    max_parallelism: jint,
    budget: jlong,
    snapshots: JObjectArray<'local>,
) -> jlong {
    jni_guard(env, move |mut env| {
        let id: String = env.get_string(&id).expect("Rust keyed UDF ID").into();
        let result = (|| {
            let kernel = KeyedKernel::resolve(kind, &id).ok_or_else(|| {
                DataFusionError::Execution(format!("Rust keyed UDF {id} is unavailable"))
            })?;
            let mut memory = OperatorMemory::unaccounted();
            memory.attach("Rust keyed UDF", budget, 0)?;
            let mut plan = KeyedPlan {
                id,
                kernel,
                key: key as usize,
                value: value as usize,
                time: usize::try_from(time).ok(),
                output: import_schema(schema),
                update_before: update_before != 0,
                max_parallelism: max_parallelism as usize,
                watermark: None,
                keys: BTreeMap::new(),
                timers: BTreeSet::new(),
                memory,
            };
            for index in 0..env.get_array_length(&snapshots).expect("partition count") {
                let restore = env
                    .with_local_frame(1, |env| -> jni::errors::Result<_> {
                        let bytes = JByteArray::from(
                            env.get_object_array_element(&snapshots, index)
                                .expect("partition"),
                        );
                        Ok(plan.restore(&env.convert_byte_array(&bytes)?))
                    })
                    .map_err(|error| {
                        DataFusionError::Execution(format!("Rust keyed UDF restore JNI: {error}"))
                    })?;
                restore?;
            }
            Ok(plan)
        })();
        boxed_or_throw(&mut env, result)
    })
}

fn export_output(
    env: &mut JNIEnv,
    result: Result<RecordBatch, DataFusionError>,
    array: jlong,
    schema: jlong,
) {
    match result {
        Ok(result) => export_record_batch(result, array, schema),
        Err(error) => {
            let _ = env.throw_new("java/lang/IllegalStateException", error.to_string());
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_pushRustKeyedFunction<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    input_array: jlong,
    input_schema: jlong,
    output_array: jlong,
    output_schema: jlong,
) -> jlong {
    jni_guard(env, move |mut env| {
        let plan = unsafe { &mut *(handle as *mut KeyedPlan) };
        let input = import_record_batch(input_array, input_schema);
        export_output(&mut env, plan.push(&input), output_array, output_schema);
        plan.memory.state_bytes() as jlong
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_watermarkRustKeyedFunction<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    watermark: jlong,
    output_array: jlong,
    output_schema: jlong,
) -> jlong {
    jni_guard(env, move |mut env| {
        let plan = unsafe { &mut *(handle as *mut KeyedPlan) };
        export_output(
            &mut env,
            plan.advance_watermark(watermark),
            output_array,
            output_schema,
        );
        plan.memory.state_bytes() as jlong
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_snapshotRustKeyedFunction<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jni::sys::jobjectArray {
    jni_guard(env, move |mut env| {
        let plan = unsafe { &*(handle as *const KeyedPlan) };
        match plan.snapshot() {
            Ok(partitions) => keyed_state_partition_array(&mut env, partitions, "Rust keyed UDF"),
            Err(error) => {
                let _ = env.throw_new("java/lang/IllegalStateException", error.to_string());
                std::ptr::null_mut()
            }
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_rustKeyedFunctionStateBytes<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    jni_guard(env, move |_| unsafe {
        (&*(handle as *const KeyedPlan)).memory.state_bytes() as jlong
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeRustKeyedFunction(
    env: JNIEnv<'_>,
    _class: JClass<'_>,
    handle: jlong,
) {
    jni_guard(env, move |_| unsafe {
        drop(from_handle::<KeyedPlan>(handle))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timed_plan() -> KeyedPlan {
        let id = "streamfusion.examples.timer-total.v1";
        KeyedPlan {
            id: id.into(),
            kernel: KeyedKernel::resolve(3, id).unwrap(),
            key: 0,
            value: 1,
            time: Some(2),
            output: Arc::new(Schema::new(vec![
                Field::new("key", DataType::Int32, true),
                Field::new("total", DataType::Int64, true),
                Field::new(
                    "rowtime",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    true,
                ),
                Field::new(ROW_KIND_COLUMN, DataType::Int8, false),
            ])),
            update_before: false,
            max_parallelism: 8,
            watermark: None,
            keys: BTreeMap::new(),
            timers: BTreeSet::new(),
            memory: OperatorMemory::unaccounted(),
        }
    }

    fn input(keys: Vec<i32>, values: Vec<i32>, times: Vec<i64>) -> RecordBatch {
        RecordBatch::try_from_iter(vec![
            ("key", Arc::new(Int32Array::from(keys)) as ArrayRef),
            ("value", Arc::new(Int32Array::from(values))),
            ("time", Arc::new(TimestampMillisecondArray::from(times))),
        ])
        .unwrap()
    }

    #[test]
    fn restore_keeps_keyed_state_and_only_the_latest_named_timer() {
        let mut live = timed_plan();
        let batch = input(vec![1, 2, 1], vec![3, 8, 4], vec![100, 100, 105]);
        assert_eq!(live.push(&batch).unwrap().num_rows(), 0);
        assert_eq!(live.advance_watermark(109).unwrap().num_rows(), 0);

        let checkpoint = live.snapshot().unwrap();
        let mut recovered = timed_plan();
        for partition in checkpoint.values() {
            recovered.restore(partition).unwrap();
        }

        for (watermark, key, total) in [(110, 2, 8), (115, 1, 7)] {
            let expected = live.advance_watermark(watermark).unwrap();
            let actual = recovered.advance_watermark(watermark).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(actual.num_rows(), 1);
            assert_eq!(
                arrow::array::cast::as_primitive_array::<Int32Type>(actual.column(0)).value(0),
                key
            );
            assert_eq!(
                arrow::array::cast::as_primitive_array::<Int64Type>(actual.column(1)).value(0),
                total
            );
            assert_eq!(
                recovered
                    .push(&input(vec![key], vec![1000], vec![watermark]))
                    .unwrap()
                    .num_rows(),
                0
            );
        }
        assert_eq!(recovered.advance_watermark(i64::MAX).unwrap().num_rows(), 0);
        assert!(recovered.snapshot().unwrap().is_empty());
    }
}
