package tech.streamfusion.hudi;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.table.cdc.HoodieCDCFileSplit;
import org.apache.hudi.source.split.HoodieCdcSourceSplit;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import tech.streamfusion.NativeExtensionLoader;
import tech.streamfusion.format.ColumnarFileCodec;
import tech.streamfusion.operator.NativeAllocator;

/** Arrow C Data boundary for the native hudi-rs library. */
final class HudiRs {
  private static final ObjectMapper JSON = new ObjectMapper();

  private static final class Library {
    static {
      NativeExtensionLoader.load(HudiRs.class, "hudi", HudiRs::nativeBuildVersion);
    }

    static boolean loaded() {
      return true;
    }
  }

  private HudiRs() {}

  static boolean isLoaded() {
    try {
      return Library.loaded();
    } catch (LinkageError unavailable) {
      return false;
    }
  }

  static boolean supportsArrowTypes(org.apache.flink.table.types.logical.RowType type) {
    return type.getFields().stream()
        .allMatch(
            field -> {
              switch (field.getType().getTypeRoot()) {
                case BOOLEAN:
                case INTEGER:
                case BIGINT:
                case FLOAT:
                case DOUBLE:
                case CHAR:
                case VARCHAR:
                case BINARY:
                case VARBINARY:
                  return true;
                default:
                  return false;
              }
            });
  }

  static String baseUri(HoodieStorage storage, StoragePath base) {
    return FSUtils.makeQualified(storage, base).toUri().toASCIIString();
  }

  /** Convert Flink/Hadoop storage paths to the spelling used by the staged Rust API. */
  static String relative(String root, String file) {
    var base = new StoragePath(root).toUri();
    var path = new StoragePath(file).toUri();
    String scheme = java.util.Objects.requireNonNullElse(base.getScheme(), "file");
    if (path.getScheme() != null
        && (!path.getScheme().equals(scheme)
            || !java.util.Objects.equals(path.getAuthority(), base.getAuthority())))
      throw new IllegalArgumentException("Hudi split path uses a different filesystem: " + file);
    var parent = Paths.get(base.getPath()).toAbsolutePath().normalize();
    var child = parent.resolve(path.getPath()).normalize();
    if (!child.startsWith(parent) || child.equals(parent))
      throw new IllegalArgumentException("Hudi split path is outside the table: " + file);
    return parent.relativize(child).toString();
  }

  static List<Map<String, Object>> cdcSplits(String root, HoodieCdcSourceSplit split) {
    return java.util.Arrays.stream(split.getChanges())
        .map(change -> cdcSplit(root, change))
        .collect(java.util.stream.Collectors.toList());
  }

  private static Map<String, Object> cdcSplit(String root, HoodieCDCFileSplit split) {
    var request = new HashMap<String, Object>();
    request.put("instant", split.getInstant());
    request.put("inference", split.getCdcInferCase().name());
    request.put(
        "files",
        split.getCdcFiles().stream()
            .map(path -> relative(root, path))
            .collect(java.util.stream.Collectors.toList()));
    split.getBeforeFileSlice().ifPresent(slice -> request.put("before", fileSlice(root, slice)));
    split.getAfterFileSlice().ifPresent(slice -> request.put("after", fileSlice(root, slice)));
    return request;
  }

  private static Map<String, Object> fileSlice(String root, FileSlice slice) {
    var paths = new HashMap<String, Object>();
    slice.getBaseFile().ifPresent(base -> paths.put("baseFile", relative(root, base.getPath())));
    paths.put(
        "logs",
        slice
            .getLogFiles()
            .map(log -> relative(root, log.getPath().toString()))
            .collect(java.util.stream.Collectors.toList()));
    return paths;
  }

  static Map<String, String> options(org.apache.hudi.common.config.HoodieConfig config) {
    var source = config.getProps();
    var result = new TreeMap<String, String>();
    source.stringPropertyNames().forEach(key -> result.put(key, source.getProperty(key)));
    return result;
  }

  static void validateFiles(
      org.apache.hudi.common.table.HoodieTableMetaClient meta,
      org.apache.flink.table.types.logical.RowType type,
      List<String> baseFiles,
      List<String> logs,
      boolean requireCommitMetadata,
      boolean merged) {
    var base = meta.getBasePath();
    String table = base.toString();
    var request =
        Map.of(
            "baseUri", baseUri(meta.getStorage(), base),
            "options", options(meta.getTableConfig()),
            "baseFiles",
                baseFiles.stream()
                    .map(
                        path -> {
                          relative(table, path);
                          return new StoragePath(path).toUri().getRawPath();
                        })
                    .collect(java.util.stream.Collectors.toList()),
            "logs",
                logs.stream()
                    .map(path -> relative(table, path))
                    .collect(java.util.stream.Collectors.toList()),
            "requireCommitMetadata", requireCommitMetadata,
            "merged", merged);
    try (var storage = new HudiStorageIO(meta.getStorage(), base, false);
        var exported = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
      Data.exportSchema(
          NativeAllocator.SHARED,
          HudiTypes.encoderSchema(type),
          NativeAllocator.DICTIONARIES,
          exported);
      try {
        inspectFiles(JSON.writeValueAsString(request), exported.memoryAddress(), storage);
      } finally {
        exported.release();
      }
    } catch (IOException failure) {
      throw new IllegalArgumentException(failure.getMessage(), failure);
    }
  }

  private static native void inspectFiles(String request, long schema, HudiStorageIO storage)
      throws IOException;

  static final class Writer implements AutoCloseable {
    private long handle;
    private final HudiStorageIO storage;

    Writer(Map<String, Object> options, Schema schema, HoodieStorage storage, StoragePath base)
        throws IOException {
      Library.loaded();
      this.storage = new HudiStorageIO(storage, base);
      try (var exported = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
        Data.exportSchema(NativeAllocator.SHARED, schema, NativeAllocator.DICTIONARIES, exported);
        try {
          handle =
              openWriter(JSON.writeValueAsString(options), exported.memoryAddress(), this.storage);
        } finally {
          exported.release();
        }
      } catch (Throwable failure) {
        try {
          close();
        } catch (IOException closing) {
          failure.addSuppressed(closing);
        }
        throw failure;
      }
    }

    boolean canWrite() {
      return writerCanWrite(handle);
    }

    void write(VectorSchemaRoot root) throws IOException {
      try (var array = ArrowArray.allocateNew(NativeAllocator.SHARED);
          var schema = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
        Data.exportVectorSchemaRoot(
            NativeAllocator.SHARED, root, NativeAllocator.DICTIONARIES, array, schema);
        try {
          writerWrite(handle, array.memoryAddress(), schema.memoryAddress());
        } finally {
          if (array.snapshot().release != 0) array.release();
          if (schema.snapshot().release != 0) schema.release();
        }
      }
    }

    <T> T finish(Class<T> statusType) throws IOException {
      long opened = handle;
      handle = 0;
      var json = finishWriter(opened);
      return json == null
          ? null
          : JSON.readerFor(statusType)
              .without(
                  com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
              .readValue(json);
    }

    @Override
    public void close() throws IOException {
      long opened = handle;
      handle = 0;
      try {
        if (opened != 0) abortWriter(opened);
      } finally {
        storage.close();
      }
    }
  }

  static final class Reader implements AutoCloseable {
    private final HudiStorageIO input;
    private long handle;

    Reader(
        Map<String, Object> options,
        Schema schema,
        Schema result,
        HoodieStorage storage,
        StoragePath base)
        throws IOException {
      Library.loaded();
      input = new HudiStorageIO(storage, base);
      try (var exported = ArrowSchema.allocateNew(NativeAllocator.SHARED);
          var returned = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
        try {
          Data.exportSchema(NativeAllocator.SHARED, schema, NativeAllocator.DICTIONARIES, exported);
          Data.exportSchema(NativeAllocator.SHARED, result, NativeAllocator.DICTIONARIES, returned);
          handle =
              openReader(
                  JSON.writeValueAsString(options),
                  exported.memoryAddress(),
                  returned.memoryAddress(),
                  input);
        } finally {
          if (exported.snapshot().release != 0) exported.release();
          if (returned.snapshot().release != 0) returned.release();
        }
      } catch (Throwable failure) {
        try {
          close();
        } catch (IOException closing) {
          failure.addSuppressed(closing);
        }
        throw failure;
      }
    }

    VectorSchemaRoot next() throws IOException {
      return ColumnarFileCodec.importBatch((array, schema) -> readNext(handle, array, schema));
    }

    @Override
    public void close() throws IOException {
      long opened = handle;
      handle = 0;
      try {
        if (opened != 0) closeReader(opened);
      } finally {
        input.close();
      }
    }
  }

  static final String PARTITION = "$hudi_partition$";
  static final String BUCKET = "$hudi_bucket$";

  static long route(String options, VectorSchemaRoot root) throws IOException {
    Library.loaded();
    try (var array = ArrowArray.allocateNew(NativeAllocator.SHARED);
        var schema = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
      Data.exportVectorSchemaRoot(
          NativeAllocator.SHARED, root, NativeAllocator.DICTIONARIES, array, schema);
      try {
        return beginWriteRoute(options, array.memoryAddress(), schema.memoryAddress());
      } finally {
        if (array.snapshot().release != 0) array.release();
        if (schema.snapshot().release != 0) schema.release();
      }
    }
  }

  static tech.streamfusion.operator.ArrowBatch nextGroup(long route) {
    int[] channel = {-1};
    var root =
        ColumnarFileCodec.importBatch(
            (array, schema) -> {
              channel[0] = nextWriteGroup(route, array, schema);
              return channel[0] >= 0;
            });
    return root == null ? null : new tech.streamfusion.operator.ArrowBatch(root, channel[0]);
  }

  private static native long beginWriteRoute(String options, long array, long schema)
      throws IOException;

  private static native int nextWriteGroup(long route, long array, long schema);

  static native void closeWriteRoute(long route);

  private static native String nativeBuildVersion();

  private static native long openWriter(String options, long schema, HudiStorageIO storage)
      throws IOException;

  private static native boolean writerCanWrite(long handle);

  private static native void writerWrite(long handle, long array, long schema) throws IOException;

  private static native String finishWriter(long handle) throws IOException;

  private static native void abortWriter(long handle);

  private static native long openReader(
      String options, long schema, long result, HudiStorageIO input) throws IOException;

  private static native boolean readNext(long handle, long array, long schema);

  private static native void closeReader(long handle);
}
