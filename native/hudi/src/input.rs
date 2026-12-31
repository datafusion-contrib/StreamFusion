// Licensed under the Apache License, Version 2.0.

// Hudi owns decoding and file-group semantics. The host already owns storage authentication.
use async_trait::async_trait;
use bytes::Bytes;
use chrono::DateTime;
use futures::stream::{self, BoxStream, StreamExt};
use jni::objects::{GlobalRef, JLongArray, JObject, JString, JValue};
use jni::{JNIEnv, JavaVM};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result,
};
use std::fmt::{self, Display, Formatter};
use std::sync::Arc;

const READ_CHUNK: u64 = 2 * 1024 * 1024;

#[derive(Clone, Debug)]
pub(crate) struct JavaStorage(Arc<Host>);

struct Host {
    vm: JavaVM,
    io: GlobalRef,
}

impl fmt::Debug for Host {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("HudiJavaStorage")
    }
}

impl Display for JavaStorage {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("HudiJavaStorage")
    }
}

impl JavaStorage {
    pub(crate) fn new(env: &JNIEnv<'_>, io: JObject<'_>) -> jni::errors::Result<Arc<Self>> {
        Ok(Arc::new(Self(Arc::new(Host {
            vm: env.get_java_vm()?,
            io: env.new_global_ref(io)?,
        }))))
    }

    async fn call<T: Send + 'static>(
        &self,
        location: Path,
        action: impl FnOnce(&mut JNIEnv<'_>, &GlobalRef, JString<'_>) -> jni::errors::Result<T>
            + Send
            + 'static,
    ) -> Result<T> {
        let host = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut env = host.vm.attach_current_thread().map_err(store_error)?;
            let result = env.with_local_frame(4, |env| {
                let path = env.new_string(location.as_ref())?;
                action(env, &host.io, path)
            });
            if env.exception_check().map_err(store_error)? {
                let error = env.exception_occurred().map_err(store_error)?;
                env.exception_clear().map_err(store_error)?;
                let missing = env
                    .is_instance_of(&error, "java/io/FileNotFoundException")
                    .unwrap_or(false);
                let exists = env
                    .is_instance_of(&error, "java/nio/file/FileAlreadyExistsException")
                    .unwrap_or(false);
                let message = env
                    .call_method(&error, "toString", "()Ljava/lang/String;", &[])
                    .and_then(|value| value.l())
                    .and_then(|value| {
                        let text = JString::from(value);
                        env.get_string(&text).map(|message| message.into())
                    })
                    .unwrap_or_else(|_| "Hudi Java storage read failed".to_owned());
                if env.exception_check().map_err(store_error)? {
                    env.exception_clear().map_err(store_error)?;
                }
                if missing {
                    return Err(Error::NotFound {
                        path: location.to_string(),
                        source: message.into(),
                    });
                }
                if exists {
                    return Err(Error::AlreadyExists {
                        path: location.to_string(),
                        source: message.into(),
                    });
                }
                return Err(store_error(message));
            }
            result.map_err(store_error)
        })
        .await
        .map_err(store_error)?
    }

    async fn metadata(&self, location: &Path) -> Result<ObjectMeta> {
        let [length, modified] = self
            .call(location.clone(), |env, io, path| {
                let value = env
                    .call_method(
                        io.as_obj(),
                        "metadata",
                        "(Ljava/lang/String;)[J",
                        &[JValue::Object(path.as_ref())],
                    )?
                    .l()?;
                let mut info = [0; 2];
                env.get_long_array_region(JLongArray::from(value), 0, &mut info)?;
                Ok(info)
            })
            .await?;
        Ok(ObjectMeta {
            location: location.clone(),
            size: length.try_into().map_err(store_error)?,
            last_modified: DateTime::from_timestamp_millis(modified)
                .ok_or_else(|| store_error("Invalid file modification time"))?,
            e_tag: None,
            version: None,
        })
    }

    async fn read(&self, location: Path, offset: u64, length: u64) -> Result<Bytes> {
        let offset: i64 = offset.try_into().map_err(store_error)?;
        let length: usize = length.try_into().map_err(store_error)?;
        self.call(location, move |env, io, path| {
            let mut bytes = vec![0; length];
            // Java borrows the buffer only until this synchronous call returns.
            let target = unsafe { env.new_direct_byte_buffer(bytes.as_mut_ptr(), bytes.len())? };
            env.call_method(
                io.as_obj(),
                "readFully",
                "(Ljava/lang/String;JLjava/nio/ByteBuffer;)V",
                &[
                    JValue::Object(path.as_ref()),
                    JValue::Long(offset),
                    JValue::Object(target.as_ref()),
                ],
            )?;
            Ok(Bytes::from(bytes))
        })
        .await
    }
}

fn store_error(error: impl Display) -> Error {
    Error::Generic {
        store: "Hudi Java storage",
        source: error.to_string().into(),
    }
}

fn unsupported() -> Error {
    Error::NotSupported {
        source: "Flink supplies the selected Hudi files through a read-only storage adapter".into(),
    }
}

#[async_trait]
impl ObjectStore for JavaStorage {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.version.is_some() {
            return Err(unsupported());
        }
        let meta = self.metadata(location).await?;
        options.check_preconditions(&meta)?;
        let range = match options.range {
            Some(range) => range.as_range(meta.size).map_err(store_error)?,
            None => 0..meta.size,
        };
        let start = if options.head { range.end } else { range.start };
        let payload = stream::try_unfold(
            (self.clone(), location.clone(), start, range.end),
            |(store, location, start, end)| async move {
                if start == end {
                    return Ok(None);
                }
                let length = (end - start).min(READ_CHUNK);
                let data = store.read(location.clone(), start, length).await?;
                Ok(Some((data, (store, location, start + length, end))))
            },
        );
        Ok(GetResult {
            payload: GetResultPayload::Stream(payload.boxed()),
            meta,
            range,
            attributes: Default::default(),
        })
    }

    async fn put_opts(
        &self,
        location: &Path,
        bytes: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        let overwrite = match options.mode {
            PutMode::Create => false,
            PutMode::Overwrite => true,
            PutMode::Update(_) => return Err(unsupported()),
        };
        self.call(location.clone(), move |env, io, path| {
            let buffers = env.new_object_array(
                bytes.as_ref().len().try_into().map_err(|_| {
                    jni::errors::Error::JniCall(jni::errors::JniError::InvalidArguments)
                })?,
                "java/nio/ByteBuffer",
                JObject::null(),
            )?;
            for (index, chunk) in bytes.iter().enumerate() {
                // Java consumes these bytes synchronously and never mutates the buffers.
                let buffer =
                    unsafe { env.new_direct_byte_buffer(chunk.as_ptr().cast_mut(), chunk.len())? };
                env.set_object_array_element(&buffers, index as i32, &buffer)?;
                env.delete_local_ref(buffer)?;
            }
            env.call_method(
                io.as_obj(),
                "put",
                "(Ljava/lang/String;[Ljava/nio/ByteBuffer;Z)V",
                &[
                    JValue::Object(path.as_ref()),
                    JValue::Object(buffers.as_ref()),
                    JValue::Bool(u8::from(overwrite)),
                ],
            )?;
            Ok(())
        })
        .await?;
        Ok(PutResult {
            e_tag: None,
            version: None,
        })
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(unsupported())
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let store = self.clone();
        locations
            .then(move |location| {
                let store = store.clone();
                async move {
                    let location = location?;
                    store
                        .call(location.clone(), |env, io, path| {
                            env.call_method(
                                io.as_obj(),
                                "delete",
                                "(Ljava/lang/String;)V",
                                &[JValue::Object(path.as_ref())],
                            )?;
                            Ok(())
                        })
                        .await?;
                    Ok(location)
                }
            })
            .boxed()
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        stream::once(async { Err(unsupported()) }).boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Err(unsupported())
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(unsupported())
    }
}
