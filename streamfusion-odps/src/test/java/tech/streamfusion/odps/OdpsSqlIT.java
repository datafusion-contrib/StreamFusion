package tech.streamfusion.odps;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import flink.connector.odps.com.aliyun.odps.Odps;
import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.aliyun.odps.account.AliyunAccount;
import flink.connector.odps.com.aliyun.odps.task.SQLTask;
import flink.connector.odps.com.aliyun.odps.tunnel.TableTunnel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tech.streamfusion.planner.NativePlanner;

@Timeout(120)
class OdpsSqlIT {
  @Test
  void projectedArrowSourceFeedsNativeComputeAndStorageArrowSink() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String name = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = name + "_input";
    String stock = name + "_stock";
    String accelerated = name + "_arrow";
    try {
      sql(odps, "CREATE TABLE " + source + "(payload STRING,id BIGINT,unused BIGINT)");
      sql(odps, "INSERT INTO " + source + " VALUES ('ignored',1,9),('wide',3,8),('null',NULL,7)");
      sql(odps, "CREATE TABLE " + stock + "(id BIGINT)");
      sql(odps, "CREATE TABLE " + accelerated + "(id BIGINT)");
      execute(endpoint, source, stock, false, false);
      execute(endpoint, source, accelerated, true, false);
      assertEquals(List.of(2L, 4L), readback(odps, endpoint, stock));
      assertEquals(readback(odps, endpoint, stock), readback(odps, endpoint, accelerated));
    } finally {
      for (String table : List.of(accelerated, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  @Test
  void primaryKeyUpsertRoutesArrowBatchesAcrossWriterSubtasks() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String target = base + "_keyed";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT, v STRING)");
      sql(
          odps,
          "CREATE TABLE "
              + target
              + "(id BIGINT NOT NULL, v STRING, PRIMARY KEY(id))"
              + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      sql(odps, "INSERT INTO " + target + " VALUES (1,'old'),(3,'keep')");
      sql(odps, "INSERT INTO " + source + " VALUES (1,'replace'),(2,'new')");
      var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
      runtime.setParallelism(2);
      var tables = StreamTableEnvironment.create(runtime);
      var planner = NativePlanner.install(tables);
      tables.executeSql(
          "CREATE TABLE src(id BIGINT NOT NULL,v STRING) WITH ("
              + options(endpoint, source)
              + ",'scan.mode'='bounded')");
      tables.executeSql(
          "CREATE TABLE dst(id BIGINT NOT NULL,v STRING,PRIMARY KEY(id) NOT ENFORCED)"
              + " WITH ("
              + options(endpoint, target)
              + ",'sink.coordinator.enable'='false','sink.operation'='upsert','sink.parallelism'='2')");
      var insert = "INSERT INTO dst SELECT id,v FROM src";
      var plan = tables.explainSql(insert);
      assertArrowPlan(plan, planner.explainSummary());
      tables.executeSql(insert).await(60, TimeUnit.SECONDS);
      assertEquals(List.of("1:replace", "2:new", "3:keep"), readKeyValues(odps, endpoint, target));
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void primaryKeyUpdatesStayColumnarThroughFlinkMaterialization() throws Exception {
    comparePrimaryKeyChanges("", List.of("1:11", "2:5"));
  }

  @Test
  void primaryKeyDeletesStayColumnarThroughFlinkMaterialization() throws Exception {
    comparePrimaryKeyChanges(" HAVING SUM(quantity) < 11", List.of("2:5"));
  }

  private static void comparePrimaryKeyChanges(String having, List<String> expected)
      throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String stock = base + "_stock";
    String accelerated = base + "_arrow";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,quantity BIGINT)");
      sql(odps, "INSERT INTO " + source + " VALUES (1,7),(2,3),(1,5),(2,2),(1,-1)");
      for (String target : List.of(stock, accelerated)) {
        sql(
            odps,
            "CREATE TABLE "
                + target
                + "(id BIGINT NOT NULL, total BIGINT, PRIMARY KEY(id))"
                + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
        boolean nativeRun = target.equals(accelerated);
        var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
        runtime.setParallelism(1);
        var tables = StreamTableEnvironment.create(runtime);
        tables
            .getConfig()
            .getConfiguration()
            .setString("table.exec.sink.upsert-materialize", "FORCE");
        var planner = nativeRun ? NativePlanner.install(tables) : null;
        tables.executeSql(
            "CREATE TABLE src(id BIGINT NOT NULL,quantity BIGINT) WITH ("
                + options(endpoint, source)
                + ",'scan.mode'='bounded','splitbatchreadsize'='1')");
        tables.executeSql(
            "CREATE TABLE dst(id BIGINT NOT NULL,total BIGINT,PRIMARY KEY(id) NOT ENFORCED) WITH ("
                + options(endpoint, target)
                + ",'sink.coordinator.enable'='false','sink.operation'='upsert')");
        String insert = "INSERT INTO dst SELECT id,SUM(quantity) FROM src GROUP BY id" + having;
        if (nativeRun) {
          String plan = tables.explainSql(insert);
          assertArrowPlan(plan, planner.explainSummary());
          assertTrue(plan.contains("upsertMaterialize=[true]"), plan);
        }
        tables.executeSql(insert).await(60, TimeUnit.SECONDS);
        assertEquals(expected, readKeyValues(odps, endpoint, target));
      }
    } finally {
      for (String name : List.of(stock, accelerated, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + name);
      }
    }
  }

  @Test
  void coordinatedTunnelWritesTheSameProjectedBatches() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String target = base + "_arrow";
    try {
      sql(odps, "CREATE TABLE " + source + "(payload STRING,id BIGINT,unused BIGINT)");
      sql(odps, "INSERT INTO " + source + " VALUES ('ignored',1,9),('wide',3,8)");
      sql(odps, "CREATE TABLE " + target + "(id BIGINT)");
      execute(endpoint, source, target, true, true);
      assertEquals(List.of(2L, 4L), readback(odps, endpoint, target));
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void tunnelPartitionsKeepBatchesColumnarThroughRoutingAndWrites() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT, ds STRING)");
      sql(odps, "INSERT INTO " + source + " VALUES (1,'a'),(2,'b'),(3,NULL),(4,'')");
      for (String mode : List.of("coordinated", "standalone", "grouped")) {
        boolean standalone = mode.equals("standalone");
        boolean group = mode.equals("grouped");
        String target = base + "_" + mode;
        try {
          sql(odps, "CREATE TABLE " + target + "(id BIGINT) PARTITIONED BY(ds STRING)");
          var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
          runtime.setParallelism(group ? 2 : 1);
          var tables = StreamTableEnvironment.create(runtime);
          var planner = NativePlanner.install(tables);
          tables.executeSql(
              "CREATE TABLE src(id BIGINT,ds STRING) WITH ("
                  + options(endpoint, source)
                  + ",'scan.mode'='bounded')");
          tables.executeSql(
              "CREATE TABLE dst(id BIGINT,ds STRING) PARTITIONED BY(ds) WITH ("
                  + options(endpoint, target)
                  + ",'sink.coordinator.enable'='true',"
                  + "'insert.arrow-writer.enable'='true','sink.partition.default-value'='missing',"
                  + "'sink.standalone.enable'='"
                  + standalone
                  + "','sink.group-partition.enable'='"
                  + group
                  + "')");
          String insert = "INSERT INTO dst SELECT id,ds FROM src";
          String plan = tables.explainSql(insert);
          assertArrowPlan(plan, planner.explainSummary());
          assertTrue(plan.contains("transport=[Tunnel]"), plan);
          tables.executeSql(insert).await(60, TimeUnit.SECONDS);
          assertEquals(List.of(1L), readback(odps, endpoint, target, "a"));
          assertEquals(List.of(2L), readback(odps, endpoint, target, "b"));
          assertEquals(List.of(3L, 4L), readback(odps, endpoint, target, "missing"));
        } finally {
          sql(odps, "DROP TABLE IF EXISTS " + target);
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  private static void execute(
      String endpoint, String source, String target, boolean nativeRun, boolean tunnel)
      throws Exception {
    var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
    runtime.setParallelism(1);
    var tables = StreamTableEnvironment.create(runtime);
    var nativePlan = nativeRun ? NativePlanner.install(tables) : null;
    tables.executeSql(
        "CREATE TABLE src(payload STRING,id BIGINT,unused BIGINT) WITH ("
            + options(endpoint, source)
            + ",'scan.mode'='bounded')");
    tables.executeSql(
        "CREATE TABLE dst(id BIGINT) WITH ("
            + options(endpoint, target)
            + (tunnel
                ? ",'sink.coordinator.enable'='true','insert.arrow-writer.enable'='true')"
                : ",'sink.coordinator.enable'='false')"));
    String insert = "INSERT INTO dst SELECT id + 1 FROM src WHERE id IS NOT NULL";
    if (nativeRun) {
      String plan = tables.explainSql(insert);
      assertArrowPlan(plan, nativePlan.explainSummary());
      if (tunnel) assertTrue(plan.contains("transport=[Tunnel]"), plan);
    }
    tables.executeSql(insert).await(60, TimeUnit.SECONDS);
  }

  private static void assertArrowPlan(String plan, String summary) {
    String diagnostics = plan + "\n" + summary;
    assertTrue(plan.contains("NativeOdpsSource"), diagnostics);
    assertTrue(plan.contains("NativeOdpsSink"), diagnostics);
    assertFalse(plan.contains("ArrowToRowData"), diagnostics);
    assertFalse(plan.contains("RowDataToArrow"), diagnostics);
  }

  private static String endpoint() {
    String endpoint = System.getProperty("emulator.endpoint");
    if (endpoint == null) throw new IllegalArgumentException("Missing emulator.endpoint");
    return endpoint;
  }

  private static Odps client(String endpoint) {
    Odps odps = new Odps(new AliyunAccount("test-ak", "test-sk"));
    odps.setEndpoint(endpoint);
    odps.setTunnelEndpoint(endpoint);
    odps.setDefaultProject("test_project");
    odps.setCurrentSchema("default");
    return odps;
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

  private static List<String> readKeyValues(Odps odps, String endpoint, String table)
      throws Exception {
    var tunnel = new TableTunnel(odps);
    tunnel.setEndpoint(endpoint);
    var session = tunnel.createDownloadSession("test_project", table);
    var result = new ArrayList<String>();
    try (var reader = session.openRecordReader(0, session.getRecordCount())) {
      flink.connector.odps.com.aliyun.odps.data.Record row;
      while ((row = reader.read()) != null) {
        Object value = row.get(1);
        if (value instanceof byte[]) value = new String((byte[]) value, StandardCharsets.UTF_8);
        result.add(row.getBigint(0) + ":" + value);
      }
    }
    result.sort(String::compareTo);
    return result;
  }

  private static List<Long> readback(Odps odps, String endpoint, String table) throws Exception {
    return readback(odps, endpoint, table, null);
  }

  private static List<Long> readback(Odps odps, String endpoint, String table, String partition)
      throws Exception {
    var tunnel = new TableTunnel(odps);
    tunnel.setEndpoint(endpoint);
    var session =
        partition == null
            ? tunnel.createDownloadSession("test_project", table)
            : tunnel.createDownloadSession(
                "test_project", table, new PartitionSpec("ds='" + partition + "'"));
    var result = new ArrayList<Long>();
    try (var reader = session.openRecordReader(0, session.getRecordCount())) {
      flink.connector.odps.com.aliyun.odps.data.Record row;
      while ((row = reader.read()) != null) {
        result.add(row.getBigint(0));
      }
    }
    result.sort(Long::compare);
    return result;
  }
}
