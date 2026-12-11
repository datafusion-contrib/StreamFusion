package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.formats.parquet.row.ParquetRowDataBuilder;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BinaryType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import tech.streamfusion.planner.NativePlanner;

@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class LegacyBinaryParquetBenchmark {
  @TempDir Path directory;

  private static RowData[] preparedRows;
  private static final RowType BINARY_ROW = RowType.of(
      new org.apache.flink.table.types.logical.LogicalType[] {new BigIntType(), new BinaryType(4)},
      new String[] {"id", "b"});

  public static void prepareRows(int rows, int width) {
    var serializer = new RowDataSerializer(BINARY_ROW);
    preparedRows = new RowData[rows];
    for (int row = 0; row < rows; row++) {
      byte[] payload = null;
      if (row % 7 != 0) {
        payload = new byte[row % (width + 1)];
        for (int index = 0; index < payload.length; index++)
          payload[index] = (byte) (row * 37 + index * 83);
      }
      preparedRows[row] = serializer.toBinaryRow(GenericRowData.of((long) row, payload)).copy();
    }
  }

  public static FSDataOutputStream output() {
    return new FSDataOutputStream() {
      private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

      @Override public void write(int value) { bytes.write(value); }
      @Override public void write(byte[] data, int offset, int length) { bytes.write(data, offset, length); }
      @Override public long getPos() { return bytes.size(); }
      @Override public void flush() {}
      @Override public void sync() {}
      @Override public void close() {}
    };
  }

  public static long measureRows(int repeats) throws Exception {
    var output = output();
    var config = new org.apache.hadoop.conf.Configuration(false);
    config.set("parquet.compression", "SNAPPY");
    var writer = ParquetRowDataBuilder.createWriterFactory(BINARY_ROW, config, true).create(output);
    long start = System.nanoTime();
    for (int repeat = 0; repeat < repeats; repeat++) {
      for (RowData row : preparedRows) writer.addElement(row);
    }
    writer.finish();
    long elapsed = System.nanoTime() - start;
    if (output.getPos() == 0) throw new IllegalStateException("Empty Flink Parquet output");
    return elapsed;
  }

  @Test
  void legacyFixedBinaryWritesActualBytes() throws Exception {
    long rows = Long.getLong("parquet.legacyBinary.rows", 200_000);
    int width = Integer.getInteger("parquet.legacyBinary.width", 264);
    int warmups = 2;
    int runs = 5;
    String payload = "0123456789é中".repeat(width);
    double[][] times = new double[2][runs];
    try (var metrics = new RecoveryExecutionMetrics()) {
      for (int trial = 0; trial < warmups + runs; trial++) {
        for (int turn = 0; turn < 2; turn++) {
          int engine = (trial + turn) % 2;
          var environment = metrics.environment(new Configuration(), 1, 0);
          var table = StreamTableEnvironment.create(environment);
          table.getConfig().set("table.exec.legacy-cast-behaviour", "ENABLED");
          table.createTemporaryView("src", environment.fromSequence(0, rows - 1)
              .map(i -> Row.of(i, i % 7 == 0 ? null : payload.substring(0, (int) (i % width))))
              .returns(Types.ROW_NAMED(new String[] {"id", "s"}, Types.LONG, Types.STRING)));
          Path output = directory.resolve(engine + "-" + trial);
          table.executeSql("CREATE TABLE files (id BIGINT, b BINARY(4)) WITH ("
              + "'connector'='filesystem', 'format'='parquet', 'path'='" + output.toUri() + "')");
          var scan = engine == 1 ? NativePlanner.install(table) : null;
          String sql = "INSERT INTO files SELECT id, CAST(s AS BINARY(4)) FROM src";
          String plan = table.explainSql(sql);
          assertEquals(engine == 1, plan.contains("NativeParquetSink"), plan);
          if (engine == 1) assertTrue(plan.contains("RowDataToArrow"), plan);
          long start = System.nanoTime();
          var result = table.executeSql(sql);
          result.await();
          double elapsed = (System.nanoTime() - start) / 1e9;
          if (scan != null) {
            assertTrue(scan.substitutions() > 0, scan.explainSummary());
            String job = result.getJobClient().orElseThrow().getJobID().toString();
            RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators().stream()
                .filter(row -> job.equals(row.get("jobId")))
                .collect(java.util.stream.Collectors.toList()), "NativeCalc");
          }
          try (var files = Files.walk(output)) {
            assertTrue(files.anyMatch(Files::isRegularFile));
          }
          if (trial >= warmups) times[engine][trial - warmups] = elapsed;
        }
      }
    }
    System.out.printf(Locale.ROOT, "[legacy-binary-parquet] rows=%d width=%d stock=%s native=%s%n",
        rows, width, Arrays.toString(times[0]), Arrays.toString(times[1]));
  }
}
