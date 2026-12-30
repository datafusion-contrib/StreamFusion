package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.hudi.configuration.FlinkOptions;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** Flink TPC-DS over stock-written COW Hudi inputs and committed Hudi outputs. */
@EnabledIfEnvironmentVariable(named = "SF_TPCDS", matches = "true")
final class HudiTpcdsBenchmark extends TpcdsBenchmark {
  private static final String RECORD_KEY = "sf_tpcds_record_key";
  private static final String NULL_LITERAL = "__STREAMFUSION_TPCDS_NULL__";

  @Override
  String connector() {
    return "hudi";
  }

  @Override
  Class<?> connectorClass() {
    return FlinkOptions.class;
  }

  @Override
  List<String> nativeLibraries() {
    return List.of("streamfusion", "streamfusion_hudi", "streamfusion_parquet");
  }

  @Override
  String sourceCounter() {
    return "nativeHudiRows";
  }

  @Override
  String fixtureWriter() {
    return "stock Flink Hudi connector, Snappy Parquet, outside timing";
  }

  @Override
  String ddl(String name, String fields, Path path) {
    return HudiBenchmarkTables.ddl(
        name,
        RECORD_KEY + " BIGINT NOT NULL," + fields,
        path,
        Integer.getInteger("sf.tpcds.parallelism", 2),
        RECORD_KEY);
  }

  @Override
  String registerInput(TableEnvironment env, String name, JsonNode schema, Path path) {
    String physical = "hudi_input_" + name;
    env.executeSql(ddl(physical, columns(schema), path));
    var fields = new ArrayList<String>();
    schema.get("columns").forEach(field -> fields.add(field.get("name").asText()));
    // Hudi resolves the record-key field against its registered physical schema.
    env.executeSql(
        "CREATE TEMPORARY VIEW "
            + name
            + " AS SELECT "
            + String.join(",", fields)
            + " FROM "
            + physical);
    return physical;
  }

  @Override
  String resultInsert(String name, String sql, RowType type) {
    return "INSERT INTO "
        + name
        + " SELECT CAST(1 AS BIGINT), answer.* FROM ("
        + sql.stripTrailing().replaceFirst(";$", "")
        + "\n) AS answer("
        + String.join(",", type.getFieldNames())
        + ")";
  }

  @Override
  RowType resultStorageType(RowType result) {
    var fields = new ArrayList<RowType.RowField>();
    for (var field : result.getFields()) {
      var type = field.getType();
      // Hudi persists SQL character types as unbounded Avro strings.
      if (type.isAnyOf(LogicalTypeRoot.CHAR, LogicalTypeRoot.VARCHAR))
        type = new VarCharType(type.isNullable(), VarCharType.MAX_LENGTH);
      fields.add(new RowType.RowField(field.getName(), type));
    }
    return new RowType(fields);
  }

  @Override
  boolean supportsNativeOutput(RowType type) {
    return type.getChildren().stream().noneMatch(HudiTpcdsBenchmark::smallDecimal);
  }

  private static boolean smallDecimal(org.apache.flink.table.types.logical.LogicalType type) {
    return type instanceof org.apache.flink.table.types.logical.DecimalType
        && ((org.apache.flink.table.types.logical.DecimalType) type).getPrecision() <= 18
        || type.getChildren().stream().anyMatch(HudiTpcdsBenchmark::smallDecimal);
  }

  @Override
  void writeFixture(
      TableEnvironment loader, String name, Path path, RowType type, Iterable<List<String>> rows)
      throws Exception {
    String fields =
        type.getFields().stream()
            .map(f -> f.getName() + " " + f.getType().asSerializableString())
            .collect(Collectors.joining(","));
    String source = "load_csv_" + name;
    String sink = "load_hudi_" + name;
    Path csv = path.resolveSibling(name + ".csv");
    try {
      try (var writer = Files.newBufferedWriter(csv, StandardOpenOption.CREATE_NEW)) {
        for (var row : rows) {
          for (int i = 0; i < row.size(); i++) {
            if (i > 0) writer.write(',');
            String raw = row.get(i);
            if (raw == null || raw.isEmpty()) {
              writer.write(NULL_LITERAL);
            } else {
              assertNotEquals(NULL_LITERAL, raw);
              writer.write('"');
              writer.write(raw.replace("\"", "\"\""));
              writer.write('"');
            }
          }
          writer.newLine();
        }
      }
      loader.executeSql(
          "CREATE TEMPORARY TABLE "
              + source
              + " ("
              + fields
              + ") WITH ('connector'='filesystem','format'='csv','csv.null-literal'='"
              + NULL_LITERAL
              + "','path'='"
              + csv.toUri().toASCIIString().replace("'", "''")
              + "')");
      loader.executeSql(ddl(sink, fields, path));
      try {
        var result = loader.executeSql(resultInsert(sink, "SELECT * FROM " + source, type));
        result.await();
        result.getJobClient().orElseThrow().getJobExecutionResult().get();
      } finally {
        loader.executeSql("DROP TABLE " + sink);
        loader.executeSql("DROP TEMPORARY TABLE " + source);
      }
    } finally {
      Files.deleteIfExists(csv);
    }
  }

  @Override
  Map<String, Object> inspect(Path path, boolean nativeWriter) throws Exception {
    var output = HudiBenchmarkTables.inspect(path);
    long files = output.get("outputFiles");
    assertEquals(nativeWriter ? files : 0, output.get("nativeOutputFiles"), path.toString());
    var details = new LinkedHashMap<String, Object>();
    details.put("rows", output.get("committedRows"));
    details.put("files", files);
    details.put("nativeFiles", output.get("nativeOutputFiles"));
    return details;
  }
}
