package tech.streamfusion.paimon;

import static org.apache.flink.table.api.DataTypes.*;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTableFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.RecoveryExecutionMetrics;
import tech.streamfusion.planner.NativePlanner;

/** Complete row-source, CONCAT, routing, file encoding and commit diagnostic; never a CI gate. */
@EnabledIfEnvironmentVariable(named = "SF_PAIMON_BYTE_STRING_BENCHMARK", matches = "true")
class PaimonByteStringSinkBenchmark {
  @Test
  void measureCompleteAppendJob() throws Exception {
    String engine = System.getProperty("sf.paimon.bytes.engine", "native");
    assertTrue(java.util.Set.of("stock", "previous", "native").contains(engine));
    int rows = Integer.getInteger("sf.paimon.bytes.rows", 1_000_000);
    int width = Integer.getInteger("sf.paimon.bytes.width", 384);
    int warmups = Integer.getInteger("sf.paimon.bytes.warmups", 1);
    int trials = Integer.getInteger("sf.paimon.bytes.trials", 3);
    try (var metrics = new RecoveryExecutionMetrics()) {
      for (int trial = -warmups; trial < trials; trial++) {
        var config =
            Configuration.fromMap(
                java.util.Map.of(
                    "streamfusion.native.enabled", Boolean.toString(!engine.equals("stock"))));
        var env = metrics.environment(config, 1, 1024L * 1024 * 1024);
        var sql = NativePlannerTestEnvironment.create(env);
        sql.getConfig().getConfiguration().addAll(config);
        var type =
            ROW(FIELD("id", INT()), FIELD("s", STRING()), FIELD("pt", INT()))
                .bridgedTo(RowData.class);
        var input =
            env.fromSequence(0, rows - 1)
                .map(
                    value ->
                        (RowData)
                            GenericRowData.of(
                                value.intValue(),
                                BinaryStringData.fromBytes(payload(value.intValue(), width)),
                                value.intValue() % 4))
                .returns(InternalTypeInfo.of((RowType) type.getLogicalType()));
        sql.createTemporaryView("src", input, Schema.newBuilder().fromRowDataType(type).build());
        Path warehouse = Files.createTempDirectory("paimon-byte-string-benchmark");
        sql.executeSql(
            "CREATE CATALOG p WITH ('type'='paimon', 'warehouse'='" + warehouse.toUri() + "')");
        sql.useCatalog("p");
        sql.executeSql(
            "CREATE TABLE output_rows (id INT, v STRING, pt INT) PARTITIONED BY (pt)"
                + " WITH ('bucket'='-1', 'write-only'='true', 'file.format'='parquet')");
        var scan = engine.equals("stock") ? null : NativePlanner.install(sql);
        long start = System.nanoTime();
        sql.executeSql(
                "INSERT INTO output_rows SELECT id, CONCAT(s, '!'), pt "
                    + "FROM default_catalog.default_database.src")
            .await();
        double millis = (System.nanoTime() - start) / 1_000_000.0;
        if (engine.equals("native")) {
          assertTrue(scan.fallbackReasons().isEmpty(), scan.explainSummary());
          RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
        } else if (engine.equals("previous")) {
          assertTrue(
              scan.fallbackReasons().stream()
                  .anyMatch(
                      reason ->
                          reason.contains(
                              "row source STRING has no verified UTF-8 or byte representation")),
              scan.explainSummary());
        }
        var table =
            FileStoreTableFactory.create(
                LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.resolve("default.db/output_rows").toUri()));
        boolean[] seen = new boolean[rows];
        var read = table.newReadBuilder();
        try (var reader = read.newRead().createReader(read.newScan().plan())) {
          reader.forEachRemaining(
              row -> {
                int id = row.getInt(0);
                assertTrue(id >= 0 && id < rows);
                assertFalse(seen[id], "duplicate id");
                seen[id] = true;
                byte[] expected = Arrays.copyOf(payload(id, width), width + 1);
                expected[width] = '!';
                assertArrayEquals(expected, row.getString(1).toBytes());
                assertEquals(id % 4, row.getInt(2));
              });
        }
        for (boolean found : seen) assertTrue(found, "missing id");
        if (engine.equals("native")) {
          for (var split : read.newScan().plan().splits()) {
            var data = (org.apache.paimon.table.source.DataSplit) split;
            for (var file : data.dataFiles()) {
              var path = new org.apache.paimon.fs.Path(data.bucketPath(), file.fileName());
              try (var reader =
                  PaimonTestCompat.parquetReader(table.fileIO(), path, file.fileSize())) {
                assertTrue(
                    reader.getFooter().getFileMetaData().getCreatedBy().contains("parquet-rs"));
              }
            }
          }
        }
        System.out.printf(
            java.util.Locale.ROOT,
            "BYTE_STRING_BENCH engine=%s rows=%d width=%d trial=%d elapsedMs=%.3f"
                + " rowsPerSecond=%.1f%n",
            engine,
            rows,
            width,
            trial,
            millis,
            rows * 1000.0 / millis);
      }
    }
  }

  private static byte[] payload(int id, int width) {
    byte[] value = new byte[width];
    for (int i = 0; i < width; i++) value[i] = (byte) ('a' + (id + i) % 26);
    byte[] prefix = Integer.toString(id).getBytes(java.nio.charset.StandardCharsets.UTF_8);
    System.arraycopy(prefix, 0, value, 0, Math.min(prefix.length, value.length));
    if (id % 17 == 0) value[width / 2] = (byte) 0xff;
    return value;
  }
}
