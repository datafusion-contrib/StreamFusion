package tech.streamfusion.hudi;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hudi.storage.StoragePath;
import tech.streamfusion.NativeExtensionLoader;
import tech.streamfusion.format.ColumnarFileCodec;
import tech.streamfusion.operator.NativeAllocator;

/** Arrow C Data boundary for the local hudi-rs preview library. */
final class HudiRs {
  private static final ObjectMapper JSON = new ObjectMapper();

  private static final class Library {
    static {
      NativeExtensionLoader.load(HudiRs.class, "hudi_preview", HudiRs::nativeBuildVersion);
    }

    static boolean loaded() {
      return true;
    }
  }

  private HudiRs() {}

  static boolean supportsStorage(String uri) {
    var scheme = new StoragePath(uri).toUri().getScheme();
    if (scheme != null && !scheme.equals("file")) return false;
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

  /** Convert Flink/Hadoop storage paths to the spelling used by the staged Rust API. */
  static String relative(String root, String file) {
    var base = new StoragePath(root).toUri();
    var path = new StoragePath(file).toUri();
    var parent = java.nio.file.Paths.get(base.getPath()).toAbsolutePath().normalize();
    var child = java.nio.file.Paths.get(path.getPath()).toAbsolutePath().normalize();
    if (!child.startsWith(parent) || child.equals(parent))
      throw new IllegalArgumentException("Hudi split path is outside the table: " + file);
    return parent.relativize(child).toString();
  }

  static Map<String, String> options(org.apache.hudi.common.config.HoodieConfig config) {
    var source = config.getProps();
    var result = new TreeMap<String, String>();
    source.stringPropertyNames().forEach(key -> result.put(key, source.getProperty(key)));
    return result;
  }

  static final class Writer implements AutoCloseable {
    private long handle;

    Writer(Map<String, Object> options, Schema schema) throws IOException {
      Library.loaded();
      try (var exported = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
        Data.exportSchema(NativeAllocator.SHARED, schema, NativeAllocator.DICTIONARIES, exported);
        try {
          handle = openWriter(JSON.writeValueAsString(options), exported.memoryAddress());
        } finally {
          exported.release();
        }
      }
    }

    String path() throws IOException {
      return writerPath(handle);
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
    public void close() {
      long opened = handle;
      handle = 0;
      if (opened != 0) abortWriter(opened);
    }
  }

  static final class Reader implements AutoCloseable {
    private long handle;

    Reader(Map<String, Object> options, Schema schema) throws IOException {
      Library.loaded();
      try (var exported = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
        Data.exportSchema(NativeAllocator.SHARED, schema, NativeAllocator.DICTIONARIES, exported);
        try {
          handle = openReader(JSON.writeValueAsString(options), exported.memoryAddress());
        } finally {
          exported.release();
        }
      }
    }

    VectorSchemaRoot next() throws IOException {
      return ColumnarFileCodec.importBatch((array, schema) -> readNext(handle, array, schema));
    }

    @Override
    public void close() {
      long opened = handle;
      handle = 0;
      if (opened != 0) closeReader(opened);
    }
  }

  private static native String nativeBuildVersion();

  private static native long openWriter(String options, long schema) throws IOException;

  private static native String writerPath(long handle) throws IOException;

  private static native boolean writerCanWrite(long handle);

  private static native void writerWrite(long handle, long array, long schema) throws IOException;

  private static native String finishWriter(long handle) throws IOException;

  private static native void abortWriter(long handle);

  private static native long openReader(String options, long schema) throws IOException;

  private static native boolean readNext(long handle, long array, long schema);

  private static native void closeReader(long handle);
}
