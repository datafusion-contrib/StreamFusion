package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.example.canonical.CanonicalFixtureFactory;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class FlinkTemporalStringIngressSqlTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void ordinaryAndReloadedTemporalJoinsKeepFlatStringKeys(boolean compiled, boolean computed)
      throws Exception {
    Path orders = directory.resolve("orders.csv"), rates = directory.resolve("rates.csv");
    Files.write(orders, sourceRows(computed, "INSERT,EUR,110", "INSERT,USD,150", "INSERT,EUR,250",
        "INSERT,GBP,260", "INSERT,USD,450"));
    Files.write(rates, sourceRows(computed, "INSERT,EUR,100", "INSERT,USD,100", "UPDATE_AFTER,USD,300"));
    var expected = List.of("+I|EUR|110|100", "+I|EUR|250|100",
        "+I|USD|150|100", "+I|USD|450|300");
    var outputType = RowType.of(new VarCharType(VarCharType.MAX_LENGTH),
        new BigIntType(), new BigIntType());
    for (boolean enabled : List.of(false, true)) {
      try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
        var table = NativePlannerTestEnvironment.create(metrics.environment(new Configuration(), 1, 0));
        table.getConfig().set("streamfusion.native.enabled", Boolean.toString(enabled));
        String time = computed ? "rt AS TO_TIMESTAMP_LTZ(v,3)" : "rt TIMESTAMP(3)";
        table.executeSql("CREATE TABLE orders(k STRING,v BIGINT," + time + ","
            + "WATERMARK FOR rt AS rt - INTERVAL '1' HOUR) WITH ('connector'='canonical-fixture',"
            + "'input'='" + orders + "','insert-only'='true')");
        table.executeSql("CREATE TABLE rates(k STRING NOT NULL,v BIGINT," + time + ","
            + "WATERMARK FOR rt AS rt - INTERVAL '1' HOUR,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('connector'='canonical-fixture','input'='" + rates + "','upsert'='true')");
        Path output = directory.resolve("result-" + enabled);
        table.executeSql("CREATE TABLE result_table(k STRING,l BIGINT,r BIGINT)"
            + " WITH ('connector'='canonical-fixture','output'='" + output + "',"
            + "'witness'='" + directory.resolve("witness-" + enabled) + "')");
        String sql = "INSERT INTO result_table SELECT o.k,o.v,r.v FROM orders AS o"
            + " JOIN rates FOR SYSTEM_TIME AS OF o.rt AS r ON o.k=r.k";
        var result = compiled
            ? table.loadPlan(PlanReference.fromJsonString(table.compilePlanSql(sql).asJsonString()))
                .execute()
            : table.executeSql(sql);
        result.await();
        var serializer = new org.apache.flink.table.runtime.typeutils.RowDataSerializer(outputType);
        var rows = new java.util.ArrayList<String>();
        for (byte[] record : CanonicalFixtureFactory.committedRecords(output)) {
          var row = serializer.deserialize(new org.apache.flink.core.memory.DataInputDeserializer(record));
          rows.add(row.getRowKind().shortString() + "|" + row.getString(0)
              + "|" + row.getLong(1) + "|" + row.getLong(2));
        }
        java.util.Collections.sort(rows);
        assertEquals(expected, rows);
        if (enabled) {
          String job = result.getJobClient().orElseThrow().getJobID().toString();
          assertTrue(metrics.recordsIn(job, "NativeTemporalJoin") > 0, metrics.nativeOperators()::toString);
          assertTrue(metrics.recordsIn(job, "NativeWatermarkAssigner") > 0, metrics.nativeOperators()::toString);
        }
      }
    }
  }

  private static List<String> sourceRows(boolean computed, String... rows) {
    return java.util.Arrays.stream(rows)
        .map(row -> computed ? row : row + "," + row.substring(row.lastIndexOf(',') + 1))
        .collect(java.util.stream.Collectors.toList());
  }
}
