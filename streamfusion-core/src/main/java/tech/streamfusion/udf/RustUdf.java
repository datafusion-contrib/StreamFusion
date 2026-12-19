package tech.streamfusion.udf;

import java.util.List;
import org.apache.flink.table.types.logical.LogicalType;
import tech.streamfusion.Native;

/** Optional binding from a Flink UDF to an implementation linked into the native engine. */
public interface RustUdf {
  /** Names the registered Rust implementation, including its version. */
  String rustFunctionId();

  enum Kind {
    TABLE(1),
    AGGREGATE(2),
    PROCESS_TABLE(3);

    private final int code;

    Kind(int code) {
      this.code = code;
    }

    public int code() {
      return code;
    }
  }

  /** Resolves a planner binding without requiring the native library for JVM fallback plans. */
  static String binding(
      Object definition, Kind kind, List<LogicalType> arguments, List<LogicalType> results) {
    if (!(definition instanceof RustUdf)) return null;
    String id = ((RustUdf) definition).rustFunctionId();
    if (id == null) return null;
    try {
      return Native.supportsRustUdf(id, kind.code, typeNames(arguments), typeNames(results))
          ? id
          : null;
    } catch (LinkageError unavailable) {
      return null;
    }
  }

  private static String[] typeNames(List<LogicalType> types) {
    return types.stream().map(type -> type.getTypeRoot().name()).toArray(String[]::new);
  }
}
