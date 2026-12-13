use crate::*;

/// An owned barrier image. Flink can encode it after the live operator resumes or closes.
pub(crate) trait HeapCheckpointView: Send + Sync {
    fn key_groups(&self) -> Vec<i32>;
    fn encode(&self, key_group: i32) -> Option<Vec<u8>>;
}

struct HeapCheckpoint(Box<dyn HeapCheckpointView>);

pub(crate) fn into_handle(view: impl HeapCheckpointView + 'static) -> jlong {
    Box::into_raw(Box::new(HeapCheckpoint(Box::new(view)))) as jlong
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_heapSnapshotKeyGroups<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jni::sys::jintArray {
    crate::bridge::jni_guard(env, move |env| {
        let snapshot = unsafe { &*(handle as *const HeapCheckpoint) };
        let groups = snapshot.0.key_groups();
        let output = env
            .new_int_array(groups.len() as i32)
            .expect("heap snapshot key groups");
        env.set_int_array_region(&output, 0, &groups)
            .expect("write heap snapshot key groups");
        output.into_raw()
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_encodeHeapSnapshotPartition<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    key_group: jint,
) -> jbyteArray {
    crate::bridge::jni_guard(env, move |env| {
        let snapshot = unsafe { &*(handle as *const HeapCheckpoint) };
        let payload = snapshot
            .0
            .encode(key_group)
            .expect("owned heap snapshot key group");
        env.byte_array_from_slice(&payload)
            .expect("allocate encoded heap snapshot partition")
            .into_raw()
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeHeapSnapshot<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_| unsafe {
        drop(from_handle::<HeapCheckpoint>(handle))
    })
}
