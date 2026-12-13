package tech.streamfusion.paimon;

import static org.apache.flink.table.api.DataTypes.*;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.RecoveryExecutionMetrics;
import tech.streamfusion.compat.FlinkTestSources;
import tech.streamfusion.planner.NativePlanner;

/** Raw Flink STRING bytes must reach a native file writer without an invalid Arrow Utf8 array. */
class PaimonByteStringSinkTest {
  private static final int ROWS = 4105;
  @TempDir Path directory;

  private static final String INSERT =
      "INSERT INTO output_rows SELECT id, s, CONCAT(s, '!'), bin, pt FROM src";

  @ParameterizedTest
  @ValueSource(ints = {-1, 2})
  @Timeout(120)
  void cachedPassthroughsAndJvmDatesKeepEightColumnFilesNative(int buckets) throws Exception {
    var type =
        ROW(
                FIELD("payload", STRING()),
                FIELD("seq", STRING()),
                FIELD("msg", STRING()),
                FIELD("pk", STRING()),
                FIELD("guid", STRING()),
                FIELD("event_time", STRING()))
            .bridgedTo(RowData.class);
    String insert =
        "INSERT INTO cached_rows SELECT CONCAT_WS('|', payload, 'tail'), seq, msg, pk, guid,"
            + " DATE_FORMAT(event_time, 'yyyyMMdd'), DATE_FORMAT(event_time, 'HH'),"
            + " DATE_FORMAT(event_time, 'mm') FROM cached_src";
    List<List<String>> twins = new ArrayList<>();
    for (boolean nativeSink : new boolean[] {false, true}) {
      var env = StreamExecutionEnvironment.getExecutionEnvironment();
      env.setParallelism(1);
      var sql = NativePlannerTestEnvironment.create(env);
      List<Integer> ids = new ArrayList<>();
      for (int id = 0; id < 12; id++) ids.add(id);
      // Construct strings after source deserialization, as the production decoder does.
      var input =
          FlinkTestSources.fromData(env, ids)
              .map(PaimonByteStringSinkTest::cachedInput)
              .returns(InternalTypeInfo.of((RowType) type.getLogicalType()));
      sql.createTemporaryView(
          "cached_src", input, Schema.newBuilder().fromRowDataType(type).build());
      Path warehouse = directory.resolve((nativeSink ? "native" : "stock") + buckets);
      sql.executeSql(
          "CREATE CATALOG p WITH ('type'='paimon', 'warehouse'='" + warehouse.toUri() + "')");
      sql.useCatalog("p");
      sql.createTemporaryView(
          "cached_src", sql.from("default_catalog.default_database.cached_src"));
      sql.executeSql(
          "CREATE TABLE cached_rows (content STRING, sort_ts STRING, md5_content STRING,"
              + " pk_fields STRING, dd_record_id STRING, ds STRING, hh STRING, mm STRING)"
              + " PARTITIONED BY(ds, hh, mm) WITH ('bucket'='"
              + buckets
              + "', 'file.format'='parquet', 'write-only'='true'"
              + (buckets > 0 ? ", 'bucket-key'='sort_ts'" : "")
              + ")");
      var scan = nativeSink ? NativePlanner.install(sql) : null;
      if (nativeSink) {
        String plan = sql.explainSql(insert);
        assertTrue(plan.contains("NativeCalc("), plan);
        assertTrue(plan.contains("NativePaimonSink("), plan);
        assertTrue(plan.contains("jvmFunctions=[DATE_FORMAT]"), plan);
      }
      sql.executeSql(insert).await();
      var table =
          FileStoreTableFactory.create(
              LocalFileIO.create(),
              new org.apache.paimon.fs.Path(warehouse.resolve("default.db/cached_rows").toUri()));
      var actual = new ArrayList<String>();
      var read = table.newReadBuilder();
      try (var reader = read.newRead().createReader(read.newScan().plan())) {
        reader.forEachRemaining(
            row -> {
              List<String> values = new ArrayList<>();
              for (int field = 0; field < 8; field++)
                values.add(bytes(row.isNullAt(field) ? null : row.getString(field).toBytes()));
              actual.add(String.join(":", values));
            });
      }
      Collections.sort(actual);
      assertEquals(ids.size(), actual.size());
      twins.add(actual);
      int files = 0;
      for (var split : read.newScan().plan().splits()) {
        var data = (DataSplit) split;
        for (var file : data.dataFiles()) {
          var path = new org.apache.paimon.fs.Path(data.bucketPath(), file.fileName());
          try (var reader = PaimonTestCompat.parquetReader(table.fileIO(), path, file.fileSize())) {
            var metadata = reader.getFooter().getFileMetaData();
            assertEquals(8, metadata.getSchema().getFieldCount());
            assertFalse(metadata.getSchema().toString().contains("$string_java_"));
            if (nativeSink) assertTrue(metadata.getCreatedBy().contains("parquet-rs"));
          }
          files++;
        }
      }
      assertTrue(files > 0);
      if (nativeSink) assertTrue(scan.fallbackReasons().isEmpty(), scan.explainSummary());
    }
    assertEquals(
        twins.get(0), twins.get(1), "raw bytes, cached strings, NULLs and JVM date partitions");
  }

  @Test
  void rawRowStringsKeepTheCalcAndAppendWriterNative() throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var sql = source(env, directory.resolve("plan"), "parquet", false, -1);
    var scan = NativePlanner.install(sql);
    sql.createStatementSet().addInsertSql(INSERT).attachAsDataStream();
    String graph = env.getStreamGraph().getStreamingPlanAsJSON();
    assertTrue(graph.contains("NativeCalc("), scan.explainSummary() + graph);
    assertTrue(graph.contains("native-paimon-bucket-route"), scan.explainSummary() + graph);
    assertFalse(graph.contains("ArrowToRowData"), graph);
    assertTrue(scan.fallbackReasons().isEmpty(), scan.explainSummary());
  }

  @ParameterizedTest
  @ValueSource(strings = {"orc", "primary-key", "compaction"})
  void unqualifiedByteWritersRetainTheStockPlan(String mode) throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    boolean primaryKey = mode.equals("primary-key");
    var sql =
        source(
            env,
            directory.resolve("fallback"),
            mode.equals("orc") ? "orc" : "parquet",
            primaryKey,
            primaryKey ? 2 : -1);
    if (mode.equals("compaction"))
      sql.executeSql("ALTER TABLE output_rows SET ('write-only'='false')");
    NativePlanner.install(sql);
    sql.createStatementSet().addInsertSql(INSERT).attachAsDataStream();
    String graph = env.getStreamGraph().getStreamingPlanAsJSON();
    assertFalse(graph.contains("native-paimon-bucket-route"), graph);
  }

  @Test
  void stockPaimonWriterCanStillFollowANativeByteCalc() throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var sql = source(env, directory.resolve("stock-boundary"), "parquet", false, -1);
    sql.getConfig().set("streamfusion.operator.paimonSink.enabled", "false");
    var scan = NativePlanner.install(sql);
    sql.createStatementSet().addInsertSql(INSERT).attachAsDataStream();
    String graph = env.getStreamGraph().getStreamingPlanAsJSON();
    assertTrue(graph.contains("NativeCalc("), scan.explainSummary() + graph);
    assertTrue(graph.contains("ArrowToRowData"), graph);
    assertFalse(graph.contains("native-paimon-bucket-route"), graph);
  }

  @ParameterizedTest
  @CsvSource({
    "-1,false,false,false",
    "-1,true,false,false",
    "2,false,false,false",
    "2,true,false,false",
    "-1,false,true,false",
    "2,true,true,false",
    "-1,false,false,true",
    "2,false,true,true"
  })
  @Timeout(120)
  void bytesAndParquetSchemaMatchTheStockWriter(
      int buckets, boolean concatWs, boolean malformedPartitions, boolean decode) throws Exception {
    List<List<String>> results = new ArrayList<>();
    List<List<String>> schemas = new ArrayList<>();
    List<java.util.Map<String, Long>> destinations = new ArrayList<>();
    for (boolean accelerated : new boolean[] {false, true}) {
      try (var metrics = new RecoveryExecutionMetrics()) {
        var env = metrics.environment(new Configuration(), 1, 0);
        Path warehouse = directory.resolve(accelerated ? "native" : "stock");
        var sql = source(env, warehouse, "parquet", false, buckets, malformedPartitions);
        var scan = accelerated ? NativePlanner.install(sql) : null;
        String expression = decode ? "FROM_BASE64(TO_BASE64(bin))"
            : concatWs ? "CONCAT_WS(',', s, '!')" : "CONCAT(s, '!')";
        sql.executeSql(INSERT.replace("CONCAT(s, '!')", expression)).await();
        FileStoreTable table =
            FileStoreTableFactory.create(
                LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.resolve("default.db/output_rows").toUri()));
        var actual = new ArrayList<String>();
        var read = table.newReadBuilder();
        try (var reader = read.newRead().createReader(read.newScan().plan())) {
          reader.forEachRemaining(
              row ->
                  actual.add(
                      row.getInt(0)
                          + ":"
                          + bytes(row.isNullAt(1) ? null : row.getString(1).toBytes())
                          + ":"
                          + bytes(row.isNullAt(2) ? null : row.getString(2).toBytes())
                          + ":"
                          + bytes(row.isNullAt(3) ? null : row.getBinary(3))
                          + ":"
                          + bytes(row.isNullAt(4) ? null : row.getString(4).toBytes())));
        }
        Collections.sort(actual);
        results.add(actual);
        var descriptors = new ArrayList<String>();
        var counts = new java.util.TreeMap<String, Long>();
        int files = 0;
        for (var split : read.newScan().plan().splits()) {
          DataSplit data = (DataSplit) split;
          String destination = bytes(data.partition().toBytes()) + "@" + data.bucket();
          for (var file : data.dataFiles()) {
            counts.merge(destination, file.rowCount(), Long::sum);
            var path = new org.apache.paimon.fs.Path(data.bucketPath(), file.fileName());
            try (var reader =
                PaimonTestCompat.parquetReader(table.fileIO(), path, file.fileSize())) {
              var metadata = reader.getFooter().getFileMetaData();
              descriptors.add(metadata.getSchema().toString());
              if (accelerated)
                assertTrue(metadata.getCreatedBy().contains("parquet-rs"), scan.explainSummary());
            }
            files++;
          }
        }
        assertTrue(files > 0);
        // File count and rolling are independent of the logical schema contract.
        schemas.add(new ArrayList<>(new java.util.TreeSet<>(descriptors)));
        destinations.add(counts);
        if (accelerated) {
          assertTrue(scan.fallbackReasons().isEmpty(), scan.explainSummary());
          RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
        }
      }
    }
    assertEquals(ROWS, results.get(0).size());
    assertTrue(results.get(0).contains("0:/w==:"
        + (decode ? "/w==" : concatWs ? "/ywh" : "/yE=") + ":/w==:cDA="));
    assertEquals(results.get(0), results.get(1));
    assertEquals(schemas.get(0), schemas.get(1), "STRING annotations and Paimon field ids");
    assertEquals(destinations.get(0), destinations.get(1), "raw partition and STRING bucket keys");
  }

  private static String bytes(byte[] value) {
    return value == null ? "NULL" : Base64.getEncoder().encodeToString(value);
  }

  private static RowData cachedInput(int id) {
    return GenericRowData.of(
        id % 3 == 0 ? null : BinaryStringData.fromBytes(new byte[] {(byte) 0xff, (byte) id}),
        BinaryStringData.fromString(id % 2 == 0 ? "\ud800" : "sequence"),
        id % 3 == 0 ? null : BinaryStringData.fromString(""),
        BinaryStringData.fromString("é🙂"),
        BinaryStringData.fromString("record" + id),
        BinaryStringData.fromString(id % 2 == 0 ? "2026-12-10 12:05:00" : "2026-12-10 13:10:00"));
  }

  private static StreamTableEnvironment source(
      StreamExecutionEnvironment env,
      Path warehouse,
      String format,
      boolean primaryKey,
      int buckets)
      throws Exception {
    return source(env, warehouse, format, primaryKey, buckets, false);
  }

  private static StreamTableEnvironment source(
      StreamExecutionEnvironment env,
      Path warehouse,
      String format,
      boolean primaryKey,
      int buckets,
      boolean malformedPartitions)
      throws Exception {
    var sql = NativePlannerTestEnvironment.create(env);
    var type =
        ROW(FIELD("id", INT()), FIELD("s", STRING()), FIELD("bin", BYTES()), FIELD("pt", STRING()))
            .bridgedTo(RowData.class);
    byte[][] values = {
      {(byte) 0xff}, {(byte) 0xc3}, {(byte) 0xc3, (byte) 0xa9}, {0}, {}, {'a', (byte) 0xe4}, null
    };
    List<RowData> rows = new ArrayList<>();
    for (int id = 0; id < ROWS; id++) {
      byte[] value = values[id % values.length];
      BinaryStringData partition = BinaryStringData.fromString("p" + id % 2);
      if (malformedPartitions && id % 11 == 10) partition = null;
      else if (malformedPartitions && id % 11 == 9)
        partition = BinaryStringData.fromBytes(new byte[] {(byte) (id % 2 == 0 ? 0xff : 0xc3)});
      rows.add(
          GenericRowData.of(
              id, value == null ? null : BinaryStringData.fromBytes(value), value, partition));
    }
    sql.createTemporaryView(
        "src",
        FlinkTestSources.fromData(env, rows, InternalTypeInfo.of((RowType) type.getLogicalType())),
        Schema.newBuilder().fromRowDataType(type).build());
    sql.executeSql(
        "CREATE CATALOG p WITH ('type'='paimon', 'warehouse'='" + warehouse.toUri() + "')");
    sql.useCatalog("p");
    // Keep the source in the active catalog as well.
    sql.createTemporaryView("src", sql.from("default_catalog.default_database.src"));
    sql.executeSql(
        "CREATE TABLE output_rows (id INT"
            + (primaryKey ? " NOT NULL" : "")
            + ", original STRING, v STRING, bin BYTES, pt STRING"
            + (primaryKey ? ", PRIMARY KEY (id, pt) NOT ENFORCED" : "")
            + ") PARTITIONED BY (pt) WITH ('bucket'='"
            + buckets
            + "', 'file.format'='"
            + format
            + "', 'write-only'='true'"
            + (buckets > 0 && !primaryKey ? ", 'bucket-key'='original'" : "")
            + ")");
    return sql;
  }
}
