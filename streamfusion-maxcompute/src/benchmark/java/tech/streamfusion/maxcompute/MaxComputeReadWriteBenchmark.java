package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import flink.connector.odps.com.aliyun.odps.Odps;
import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.aliyun.odps.account.AliyunAccount;
import flink.connector.odps.com.aliyun.odps.data.Record;
import flink.connector.odps.com.aliyun.odps.task.SQLTask;
import flink.connector.odps.com.aliyun.odps.tunnel.TableTunnel;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import jdk.jfr.Recording;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.api.Test;
import tech.streamfusion.planner.NativePlanner;

/** End-to-end planner, projected ODPS read, calculation and ODPS upload against the emulator. */
class MaxComputeReadWriteBenchmark {
  private enum Mode {
    STOCK,
    HOST,
    NATIVE
  }

  @Test
  void compareBothRoutes() throws Exception {
    String endpoint = System.getProperty("emulator.endpoint");
    int count = Integer.getInteger("maxcompute.benchmark.rows", 32768);
    int partitions = Integer.getInteger("maxcompute.benchmark.partitions", 0);
    boolean partitionDefaults = Boolean.getBoolean("maxcompute.benchmark.partition-defaults");
    assertTrue(count > 0 && partitions >= 0 && partitions <= count);
    assertTrue(!partitionDefaults || partitions > 0);
    int samples = Integer.getInteger("maxcompute.benchmark.samples", 5);
    int warmups = Integer.getInteger("maxcompute.benchmark.warmups", 2);
    Path profileDirectory =
        System.getProperty("maxcompute.benchmark.profiles") == null
            ? null
            : Path.of(System.getProperty("maxcompute.benchmark.profiles"));
    var odps = new Odps(new AliyunAccount("test-ak", "test-sk"));
    odps.setEndpoint(endpoint);
    odps.setTunnelEndpoint(endpoint);
    odps.setDefaultProject("test_project");
    odps.setCurrentSchema("default");
    var tunnel = new TableTunnel(odps);
    tunnel.setEndpoint(endpoint);
    String name = "profile_" + UUID.randomUUID().toString().replace("-", "");
    String src = name + "_src";
    try {
      sql(odps, "CREATE TABLE " + src + "(id BIGINT,name STRING,extra BIGINT"
          + (partitions == 0 ? "" : ",ds STRING") + ")");
      var upload = tunnel.createUploadSession("test_project", src);
      try (var writer = upload.openRecordWriter(0)) {
        for (int i = 0; i < count; i++) {
          var row = upload.newRecord();
          row.setBigint(0, (long) i);
          row.setString(1, "row-" + (i % 4119));
          row.setBigint(2, (long) i + 100);
          if (partitions != 0) {
            int partition = i % partitions;
            if (!partitionDefaults || partition != 0) row.setString(3, "p" + partition);
            else if (i / partitions % 2 == 1) row.setString(3, "");
          }
          writer.write(row);
        }
      }
      upload.commit(new Long[] {0L});
      var modes = Mode.values();
      for (int sample = -warmups; sample < samples; sample++) {
        for (int index = 0; index < modes.length; index++) {
          Mode mode = modes[Math.floorMod(sample + index, modes.length)];
          trial(endpoint, odps, tunnel, src, count, partitions, sample, mode, null);
        }
      }
      if (profileDirectory != null) {
        for (Mode mode : modes) {
          trial(
              endpoint,
              odps,
              tunnel,
              src,
              count,
              partitions,
              samples,
              mode,
              profileDirectory.resolve(mode.name().toLowerCase(Locale.ROOT) + ".jfr"));
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + src);
    }
  }

  private static void trial(
      String endpoint,
      Odps odps,
      TableTunnel tunnel,
      String source,
      int rows,
      int partitions,
      int sample,
      Mode mode,
      Path recording)
      throws Exception {
    String label = mode.name().toLowerCase(Locale.ROOT);
    String target = source + "_" + label + "_" + (sample < 0 ? "warmup_" + -sample : sample);
    sql(odps, "CREATE TABLE " + target + "(id BIGINT,name STRING)"
        + (partitions == 0 ? "" : " PARTITIONED BY(ds STRING)"));
    try {
      long nanos = run(endpoint, source, target, partitions, mode, recording);
      verifyOutput(tunnel, target, rows, partitions);
      if (recording == null && sample >= 0) {
        System.out.printf(
            Locale.ROOT,
            "ODPS benchmark %s trial=%d rows=%d elapsed_ms=%.3f%n",
            label,
            sample + 1,
            rows,
            nanos / 1_000_000.0);
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
    }
  }

  private static void verifyOutput(TableTunnel tunnel, String table, int rows, int partitions)
      throws Exception {
    var seen = new BitSet(rows);
    if (partitions == 0) {
      var download = tunnel.createDownloadSession("test_project", table);
      verifyPartition(download, rows, 0, 1, seen);
    } else {
      for (int partition = 0; partition < partitions; partition++) {
        var download = tunnel.createDownloadSession("test_project", "default", table,
            new PartitionSpec("ds='p" + partition + "'"), false);
        verifyPartition(download, rows, partition, partitions, seen);
      }
    }
    assertEquals(rows, seen.cardinality());
  }

  private static void verifyPartition(
      TableTunnel.DownloadSession download, int rows, int partition, int partitions, BitSet seen)
      throws Exception {
    long count = (rows - 1L - partition) / partitions + 1;
    assertEquals(count, download.getRecordCount());
    try (var reader = download.openRecordReader(0, count)) {
      Record row;
      while ((row = reader.read()) != null) {
        long id = row.getBigint(0);
        assertTrue(id >= 1 && id <= rows, "Unexpected output id " + id);
        int sourceId = (int) id - 1;
        assertEquals(partition, sourceId % partitions);
        assertFalse(seen.get(sourceId), "Duplicate output id " + id);
        seen.set(sourceId);
        assertEquals("row-" + sourceId % 4119, row.getString(1));
      }
    }
  }

  private static long run(
      String endpoint, String src, String dst, int partitions, Mode mode, Path profilePath)
      throws Exception {
    String property = "streamfusion.maxcompute.enabled";
    String previous = System.getProperty(property);
    try {
      System.setProperty(property, Boolean.toString(mode == Mode.NATIVE));
      return execute(endpoint, src, dst, partitions, mode, profilePath);
    } finally {
      if (previous == null) System.clearProperty(property);
      else System.setProperty(property, previous);
    }
  }

  private static long execute(
      String endpoint, String src, String dst, int partitions, Mode mode, Path profilePath)
      throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    if (mode != Mode.STOCK) NativePlanner.install(table);
    String partitionColumn = partitions == 0 ? "" : ",ds STRING";
    table.executeSql(
        "CREATE TABLE src(id BIGINT,name STRING,extra BIGINT" + partitionColumn + ") WITH ("
            + options(endpoint, src)
            + ",'scan.mode'='bounded','splitbatchreadsize'='256')");
    String fileCache = System.getProperty("maxcompute.benchmark.file-cache");
    boolean partitionDefaults = Boolean.getBoolean("maxcompute.benchmark.partition-defaults");
    boolean tunnel = (partitions != 0 && !partitionDefaults) || fileCache != null
        || Boolean.getBoolean("maxcompute.benchmark.tunnel");
    String writeOptions = tunnel ? "" : ",'sink.coordinator.enable'='false'";
    if (fileCache != null) {
      writeOptions =
          ",'sink.coordinator.enable'='true','sink.file-cached.enable'='true',"
              + "'insert.arrow-writer.enable'='true','sink.file-cached.writer.num'='1',"
              + "'sink.file-cached.tmp.dirs'='" + fileCache.replace("'", "''") + "'";
    }
    if (partitionDefaults) writeOptions += ",'sink.partition.default-value'='p0'";
    table.executeSql(
        "CREATE TABLE dst(id BIGINT,name STRING" + partitionColumn + ")"
            + (partitions == 0 ? "" : " PARTITIONED BY(ds)")
            + " WITH ("
            + options(endpoint, dst)
            + writeOptions
            + ",'insert.arrow-writer.batch-size'='256')");
    String query = "INSERT INTO dst SELECT id + 1,name" + (partitions == 0 ? "" : ",ds") + " FROM src";
    String plan = table.explainSql(query);
    if (mode == Mode.NATIVE) {
      assertTrue(
          plan.contains("NativeMaxComputeSource")
              && plan.contains("NativeMaxComputeSink")
              && !plan.contains("ArrowToRowData")
              && !plan.contains("RowDataToArrow"),
          plan);
      if (tunnel) assertTrue(plan.contains("transport=[Tunnel]"), plan);
      if (fileCache != null) assertTrue(plan.contains("fileCached=[true]"), plan);
    } else if (mode == Mode.HOST) {
      assertTrue(plan.contains("ArrowToRowData") && plan.contains("RowDataToArrow"), plan);
    }
    if (profilePath == null) {
      long start = System.nanoTime();
      table.executeSql(query).await(60, TimeUnit.SECONDS);
      return System.nanoTime() - start;
    }
    try (var recording = new Recording(jdk.jfr.Configuration.getConfiguration("profile"))) {
      recording.enable("jdk.ObjectAllocationSample");
      recording.enable("jdk.ExecutionSample").withPeriod(java.time.Duration.ofMillis(5));
      recording.start();
      table.executeSql(query).await(60, TimeUnit.SECONDS);
      recording.stop();
      recording.dump(profilePath);
      return 0;
    }
  }

  private static String options(String endpoint, String table) {
    return "'connector'='maxcompute','table.name'='test_project."
        + table
        + "',"
        + "'odps.project.name'='test_project','odps.end.point'='"
        + endpoint
        + "',"
        + "'odps.tunnel.end.point'='"
        + endpoint
        + "',"
        + "'odps.access.id'='test-ak','odps.access.key'='test-sk'";
  }

  private static void sql(Odps odps, String statement) throws Exception {
    SQLTask.run(odps, statement).waitForSuccess();
  }
}
