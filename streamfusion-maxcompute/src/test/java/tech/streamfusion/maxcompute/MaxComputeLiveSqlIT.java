package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aliyun.credentials.api.ICredentials;
import com.aliyun.credentials.api.ICredentialsProvider;
import flink.connector.odps.com.aliyun.odps.Instance;
import flink.connector.odps.com.aliyun.odps.Odps;
import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.aliyun.odps.credentials.Credentials;
import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import flink.connector.odps.com.aliyun.odps.task.SQLTask;
import flink.connector.odps.com.aliyun.odps.tunnel.TableTunnel;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.odps.util.OdpsUtils;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.planner.NativePlanner;

/** Compares the two SQL runtimes against dedicated, short-lived MaxCompute tables. */
@EnabledIfSystemProperty(named = "maxcompute.e2e.allow-write", matches = "true")
@Timeout(420)
public class MaxComputeLiveSqlIT {
  private static final String PARTITIONED = " PARTITIONED BY (ds STRING)";
  private static final String PARTITION_KEYS = " PARTITIONED BY (ds)";
  private static final String DELTA =
      " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')";
  private static final String CHANGE_LOG =
      " TBLPROPERTIES('transactional'='true','write.bucket.num'='4',"
          + "'acid.cdc.mode.enable'='true','acid.cdc.build.async'='false',"
          + "'cdc.insert.into.passthrough.enable'='true')";
  private static final String DATA = "id BIGINT,payload STRING,quantity BIGINT";
  private static final String KEYED_DATA = "id BIGINT NOT NULL,payload STRING,quantity BIGINT";

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  void projectedAppendRoundTrip(boolean nativeRun, boolean tunnel) throws Exception {
    try (var service = new Service()) {
      String input = service.create("(" + DATA + ")" + PARTITIONED);
      String output = service.create("(id BIGINT,quantity BIGINT)" + PARTITIONED);
      service.addPartitions(input);
      service.addPartitions(output);
      service.insert(input, "west", "(1,'discard',10),(2,'discard',20)");
      service.insert(input, "east", "(90,'ignored partition',90)");

      var tables = batch(nativeRun);
      tables.executeSql("CREATE TABLE src(" + DATA + ",ds STRING)" + PARTITION_KEYS
          + service.options(input, "'scan.mode'='bounded','splitstrategy'='ROW_OFFSET'"));
      tables.executeSql("CREATE TABLE dst(id BIGINT,quantity BIGINT,ds STRING)" + PARTITION_KEYS
          + service.options(output, "'sink.coordinator.enable'='" + tunnel
              + "','insert.arrow-writer.enable'='true'"));
      String query = "INSERT INTO dst SELECT id,quantity+1,ds FROM src WHERE ds='west'";
      assertColumnarInsert(tables, query, nativeRun);
      awaitInsert(tables.executeSql(query));
      assertEquals(List.of("1:11", "2:21"), service.readback(output, "west"));
      assertEquals(List.of(), service.readback(output, "east"));
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  void projectedAppendRoutesTypedWarehousePartitions(boolean nativeRun, boolean tunnel) throws Exception {
    try (var service = new Service()) {
      String keys = "byte_key,short_key,int_key,long_key,region";
      String typed = "byte_key TINYINT,short_key SMALLINT,int_key INT,long_key BIGINT,region VARCHAR(8)";
      String west = "byte_key='-7',short_key='-300',int_key='-70000',long_key='-4294967296',region='west'";
      String east = "byte_key='7',short_key='300',int_key='70000',long_key='4294967296',region='east'";
      String partitioned = " PARTITIONED BY (" + typed + ")";
      String input = service.create("(" + DATA + ")" + partitioned);
      String output = service.create("(id BIGINT,quantity BIGINT)" + partitioned);
      for (String table : List.of(input, output)) {
        service.sql("ALTER TABLE " + service.qualified(table)
            + " ADD PARTITION(" + west + ") PARTITION(" + east + ")");
      }
      service.sql("INSERT INTO " + service.qualified(input)
          + " PARTITION(" + west + ") VALUES (1,'discard',10),(2,'discard',20)");
      service.sql("INSERT INTO " + service.qualified(input)
          + " PARTITION(" + east + ") VALUES (9,'discard',90)");

      var tables = batch(nativeRun);
      tables.getConfig().set("table.exec.resource.default-parallelism", "2");
      String partitionKeys = " PARTITIONED BY (" + keys + ")";
      tables.executeSql("CREATE TABLE src(" + DATA + "," + typed + ")" + partitionKeys
          + service.options(input, "'scan.mode'='bounded','splitstrategy'='ROW_OFFSET'"));
      tables.executeSql("CREATE TABLE dst(id BIGINT,quantity BIGINT," + typed + ")" + partitionKeys
          + service.options(output, "'sink.coordinator.enable'='" + tunnel + "',"
              + "'sink.group-partition.enable'='" + tunnel + "','insert.arrow-writer.enable'='true'"));
      String query = "INSERT INTO dst SELECT id,quantity+1," + keys + " FROM src";
      assertColumnarInsert(tables, query, nativeRun);
      awaitInsert(tables.executeSql(query));
      assertEquals(List.of("1:11", "2:21"), service.readback(output, new PartitionSpec(west)));
      assertEquals(List.of("9:91"), service.readback(output, new PartitionSpec(east)));
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  void latestPartitionIgnoresLateWritesToRetiredPartitions(boolean nativeRun, boolean materializedView)
      throws Exception {
    try (var service = new Service()) {
      String base = service.create("(" + KEYED_DATA + ",PRIMARY KEY(id))"
          + PARTITIONED + CHANGE_LOG);
      String view = materializedView ? service.createLatestView(base) : null;
      publish(service, base, view, "p01", "(1,'discard',10)");

      var tables = streaming(nativeRun);
      tables.executeSql("CREATE TABLE latest_src(" + KEYED_DATA + ",ds STRING,"
          + "PRIMARY KEY(id) NOT ENFORCED)" + PARTITION_KEYS
          + service.options(materializedView ? view : base, "'scan.mode'='from-snapshot',"
              + "'scan.snapshot-version'='1','scan.incremental.mode'='cdc','splitstrategy'='BUCKET',"
              + "'scan.partition.latest'='true','scan.partition.ready-mode'='partition-visible',"
              + "'continuousDiscoveryInterval'='30 s'"));
      String query = "SELECT id,quantity+1,ds FROM latest_src";
      assertSource(tables, query, nativeRun);
      var running = tables.executeSql(query);
      try (var rows = running.collect()) {
        assertTrue(rows.hasNext());
        assertEquals(Row.of(1L, 11L, "p01"), rows.next());
        publish(service, base, view, "p02", "(2,'discard',20)");
        assertTrue(rows.hasNext());
        assertEquals(Row.of(2L, 21L, "p02"), rows.next());
        publish(service, base, view, "p01", "(99,'late',99)");
        publish(service, base, view, "p02", "(3,'discard',30)");
        assertTrue(rows.hasNext());
        assertEquals(Row.of(3L, 31L, "p02"), rows.next());
      } finally {
        cancelRunning(running);
      }
    }
  }

  private static void publish(Service service, String base, String view, String partition, String values)
      throws Exception {
    service.insert(base, partition, values);
    if (view != null) service.dlmvSql("ALTER MATERIALIZED VIEW " + service.qualified(view)
        + " REBUILD PARTITION(ds=" + literal(partition) + ")");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void physicalBucketsAndChangeWindows(boolean nativeRun) throws Exception {
    try (var service = new Service()) {
      String table = service.create("(" + KEYED_DATA + ",PRIMARY KEY(id))"
          + PARTITIONED + CHANGE_LOG);
      service.addPartitions(table);
      service.insert(table, "west", "(17,'unselected',10)");
      service.insert(table, "east", "(90,'ignored partition',90)");
      long start = service.version(table);

      var bounded = batch(nativeRun);
      bounded.executeSql("CREATE TABLE bucket_scan(" + KEYED_DATA + ",ds STRING,"
          + "bucket INT METADATA FROM 'bucket_id' VIRTUAL,PRIMARY KEY(id) NOT ENFORCED)"
          + PARTITION_KEYS
          + service.options(table, "'scan.mode'='bounded','splitstrategy'='BUCKET'"));
      String buckets = "SELECT id,quantity,bucket FROM bucket_scan WHERE ds='west'";
      assertSource(bounded, buckets, nativeRun);
      try (var rows = bounded.executeSql(buckets).collect()) {
        assertTrue(rows.hasNext());
        Row row = rows.next();
        assertEquals(17L, row.getField(0));
        assertEquals(10L, row.getField(1));
        int bucket = (int) row.getField(2);
        assertTrue(bucket >= 0, "Expected a physical bucket, received " + bucket);
        assertFalse(rows.hasNext());
      }

      String startTimestamp = service.timestamp();
      service.sql("UPDATE " + service.qualified(table) + " SET quantity=20"
          + " WHERE ds='west' AND id=17");
      service.sql("DELETE FROM " + service.qualified(table) + " WHERE ds='west' AND id=17");
      long end = service.version(table);
      assertTrue(end > start);
      String endTimestamp = service.timestamp();
      assertTrue(startTimestamp.compareTo(endTimestamp) < 0);
      String scan = "(" + KEYED_DATA + ",ds STRING,"
          + "PRIMARY KEY(id) NOT ENFORCED)" + PARTITION_KEYS;
      bounded.executeSql("CREATE TABLE changes" + scan + service.options(table,
          "'scan.mode'='incremental','scan.incremental.mode'='cdc','scan.incremental-between'='"
              + start + "," + end + "'"));
      String changes = "SELECT id,quantity FROM changes WHERE ds='west'";
      assertSource(bounded, changes, nativeRun);
      var expected = List.of("-U17:10", "+U17:20", "-D17:20");
      assertEquals(expected, readChanges(bounded.executeSql(changes), -1));

      var continuous = streaming(nativeRun);
      continuous.executeSql("CREATE TABLE changes" + scan + service.options(table,
          "'scan.mode'='from-snapshot','scan.incremental.mode'='cdc','scan.snapshot-version'='"
              + end + "','continuousDiscoveryInterval'='30 s'"));
      assertSource(continuous, changes, nativeRun);
      var running = continuous.executeSql(changes);
      try {
        service.insert(table, "west", "(23,'unselected',30)");
        assertEquals(List.of("+I23:30"), readChanges(running, 1));
      } finally {
        cancelRunning(running);
      }

      // The insert after the end timestamp must be absent from the bounded scan.
      bounded.executeSql("CREATE TABLE timed_changes" + scan + service.options(table,
          "'scan.mode'='incremental','scan.incremental.mode'='cdc',"
              + "'scan.incremental-between-timestamp'='" + startTimestamp + "," + endTimestamp + "'"));
      String timedChanges = "SELECT id,quantity FROM timed_changes WHERE ds='west'";
      assertSource(bounded, timedChanges, nativeRun);
      assertEquals(expected, readChanges(bounded.executeSql(timedChanges), -1));

      continuous.executeSql("CREATE TABLE timed_changes" + scan + service.options(table,
          "'scan.mode'='from-timestamp','scan.incremental.mode'='cdc','scan.timestamp'='"
              + endTimestamp + "','continuousDiscoveryInterval'='30 s'"));
      assertSource(continuous, timedChanges, nativeRun);
      var fromTimestamp = continuous.executeSql(timedChanges);
      try (var rows = fromTimestamp.collect()) {
        assertTrue(rows.hasNext());
        assertEquals("+I23:30", changeRecord(rows.next()));
        service.insert(table, "west", "(29,'unselected',40)");
        assertTrue(rows.hasNext());
        assertEquals("+I29:40", changeRecord(rows.next()));
      } finally {
        cancelRunning(fromTimestamp);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void realTimeUpsertsPersistInTheirPartitions(boolean nativeRun) throws Exception {
    try (var service = new Service()) {
      String input = service.create("(" + DATA + ")" + PARTITIONED);
      String output = service.create("(id BIGINT NOT NULL,quantity BIGINT,PRIMARY KEY(id))"
          + PARTITIONED + DELTA);
      service.addPartitions(input);
      service.addPartitions(output);
      service.insert(input, "west", "(17,'unselected',99)");
      service.insert(input, "east", "(17,'unselected',77)");
      service.insert(output, "west", "(17,10),(18,30)");
      service.insert(output, "east", "(17,11)");

      var tables = streaming(nativeRun);
      tables.getConfig().set("table.exec.resource.default-parallelism", "2");
      tables.executeSql("CREATE TABLE src(" + DATA + ",ds STRING)" + PARTITION_KEYS
          + service.options(input, "'scan.mode'='bounded','splitstrategy'='BYTE_SIZE'"));
      tables.executeSql("CREATE TABLE dst(id BIGINT NOT NULL,quantity BIGINT,ds STRING,"
          + "PRIMARY KEY(id,ds) NOT ENFORCED)" + PARTITION_KEYS
          + service.options(output, "'sink.coordinator.enable'='false','sink.operation'='upsert',"
              + "'sink.parallelism'='2'"));
      String query = "INSERT INTO dst SELECT id,quantity,ds FROM src";
      assertColumnarInsert(tables, query, nativeRun);
      awaitInsert(tables.executeSql(query));
      assertEquals(List.of("17:99", "18:30"), service.readback(output, "west"));
      assertEquals(List.of("17:77"), service.readback(output, "east"));
    }
  }

  private static TableEnvironment batch(boolean nativeRun) throws Exception {
    return nativeRun
        ? NativePlannerTestEnvironment.createBatch(new Configuration())
        : TableEnvironment.create(EnvironmentSettings.inBatchMode());
  }

  private static StreamTableEnvironment streaming(boolean nativeRun) {
    var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
    runtime.setParallelism(1);
    var tables = StreamTableEnvironment.create(runtime);
    if (nativeRun) NativePlanner.install(tables);
    return tables;
  }

  private static void assertColumnarInsert(TableEnvironment tables, String query, boolean nativeRun) {
    var planner = ((TableEnvironmentImpl) tables).getPlanner();
    var operation = (ModifyOperation) planner.getParser().parse(query).get(0);
    var names = planner.translate(List.of(operation)).stream()
        .flatMap(transformation -> transformation.getTransitivePredecessors().stream())
        .map(Transformation::getName).collect(Collectors.toList());
    assertEquals(nativeRun, names.contains("NativeMaxComputeSource"), names.toString());
    assertEquals(nativeRun, names.stream().anyMatch(name -> name.contains("NativeMaxComputeSink")),
        names.toString());
    if (nativeRun) {
      assertFalse(names.stream().anyMatch(name -> name.contains("ArrowToRowData")
          || name.contains("RowDataToArrow")), names.toString());
    }
  }

  private static void assertSource(TableEnvironment tables, String query, boolean nativeRun) {
    String plan = tables.explainSql(query);
    assertEquals(nativeRun,
        plan.contains("NativeConnectorSource") || plan.contains("NativeMaxComputeSource"), plan);
  }

  private static List<String> readChanges(TableResult result, int limit) throws Exception {
    var captured = new ArrayList<String>();
    try (var rows = result.collect()) {
      while ((limit < 0 || captured.size() < limit) && rows.hasNext()) {
        captured.add(changeRecord(rows.next()));
      }
    }
    return captured;
  }

  private static String changeRecord(Row row) {
    return row.getKind().shortString() + row.getField(0) + ":" + row.getField(1);
  }

  private static void awaitInsert(TableResult result) throws Exception {
    try {
      result.await(120, TimeUnit.SECONDS);
    } catch (Exception failure) {
      try {
        cancelRunning(result);
      } catch (Exception cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private static void cancelRunning(TableResult result) throws Exception {
    var job = result.getJobClient().orElseThrow();
    try {
      if (!job.getJobStatus().get(20, TimeUnit.SECONDS).isGloballyTerminalState()) {
        job.cancel().get(30, TimeUnit.SECONDS);
      }
    } catch (IllegalStateException closed) {
      // Closing the result can already have stopped the local MiniCluster.
    }
  }

  /** Flink sees the provider class name while the task obtains credentials from its environment. */
  public static final class EnvironmentCredentials implements ICredentialsProvider {
    @Override
    public ICredentials getCredentials() {
      return new Credentials(required("MAXCOMPUTE_ACCESS_ID"), required("MAXCOMPUTE_ACCESS_KEY"),
          System.getenv("MAXCOMPUTE_SECURITY_TOKEN"));
    }

    @Override
    public String getProviderName() {
      return "streamfusion-maxcompute-e2e";
    }

    @Override
    public void close() {}
  }

  private static final class Service implements AutoCloseable {
    private final String project = identifier(required("MAXCOMPUTE_PROJECT"));
    private final String schema = identifier(System.getenv().getOrDefault("MAXCOMPUTE_SCHEMA", "default"));
    private final String endpoint = endpoint(required("MAXCOMPUTE_ENDPOINT"));
    private final String tunnelEndpoint = System.getenv("MAXCOMPUTE_TUNNEL_ENDPOINT");
    private final String region = System.getenv("MAXCOMPUTE_REGION_ID");
    private final ArrayDeque<Callable<Instance>> cleanup = new ArrayDeque<>();
    private final Odps odps;

    Service() {
      required("MAXCOMPUTE_ACCESS_ID");
      required("MAXCOMPUTE_ACCESS_KEY");
      var conf = new OdpsConf(null, null, endpoint, project,
          tunnelEndpoint == null ? null : endpoint(tunnelEndpoint));
      conf.setCredentialsProviderClass(EnvironmentCredentials.class.getName());
      conf.setRegionId(region);
      conf.setSignatureCorporation("aliyun");
      odps = OdpsUtils.getOdps(conf);
      odps.setCurrentSchema(schema);
    }

    String create(String declaration) throws Exception {
      String table = reserveName();
      cleanup.addFirst(() -> sql("DROP TABLE IF EXISTS " + qualified(table)));
      sql("CREATE TABLE " + qualified(table) + declaration + " LIFECYCLE 1");
      return table;
    }

    String createLatestView(String base) throws Exception {
      String view = reserveName();
      cleanup.addFirst(() -> dlmvSql("DROP MATERIALIZED VIEW IF EXISTS " + qualified(view)));
      dlmvSql("CREATE MATERIALIZED VIEW " + qualified(view) + " PRIMARY KEY(id) LIFECYCLE 1"
          + " BUILD DEFERRED PARTITIONED ON(ds) TBLPROPERTIES('refresh_mode'='incremental',"
          + "'enable_auto_refresh'='false','acid.cdc.mode.enable'='true',"
          + "'acid.cdc.build.async'='false','write.bucket.num'='4',"
          + "'refresh_job_settings'='set odps.task.major.version=sql_flighting_dlmv;')"
          + " AS SELECT id,payload,quantity,ds FROM " + qualified(base));
      return view;
    }

    private String reserveName() throws Exception {
      String table = "sf_e2e_" + UUID.randomUUID().toString().replace("-", "");
      assertFalse(odps.tables().exists(project, schema, table));
      return table;
    }

    String qualified(String table) {
      return project + "." + schema + "." + table;
    }

    String options(String table, String extra) {
      return " WITH ('connector'='maxcompute','table.name'=" + literal(qualified(table))
          + ",'odps.project.name'=" + literal(project) + ",'odps.end.point'=" + literal(endpoint)
          + ",'odps.namespace.schema'='true'"
          + ",'odps.credentials.provider'=" + literal(EnvironmentCredentials.class.getName())
          + (tunnelEndpoint == null ? "" : ",'odps.tunnel.end.point'=" + literal(tunnelEndpoint))
          + (region == null ? "" : ",'odps.region.id'=" + literal(region))
          + "," + extra + ")";
    }

    Instance sql(String statement) throws Exception {
      return sql(statement, Map.of());
    }

    Instance dlmvSql(String statement) throws Exception {
      return sql(statement, Map.of("odps.task.major.version", "sql_flighting_dlmv"));
    }

    private Instance sql(String statement, Map<String, String> extra) throws Exception {
      var settings = new HashMap<>(Map.of("odps.namespace.schema", "true",
          "odps.sql.allow.namespace.schema", "true", "odps.sql.type.system.odps2", "true"));
      settings.putAll(extra);
      var instance = SQLTask.run(odps, project, statement, settings, null);
      instance.waitForSuccess();
      return instance;
    }

    String timestamp() throws Exception {
      var rows = SQLTask.getResult(sql(
          "SELECT TO_CHAR(CURRENT_TIMESTAMP(), 'yyyy-mm-dd hh:mi:ss.ff3')"));
      assertEquals(1, rows.size());
      String timestamp = rows.get(0).getString(0);
      assertNotNull(timestamp, "MaxCompute returned no service timestamp");
      assertTrue(timestamp.matches("\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}\\.\\d{3}"), timestamp);
      return timestamp;
    }

    void addPartitions(String table) throws Exception {
      sql("ALTER TABLE " + qualified(table) + " ADD PARTITION(ds='west') PARTITION(ds='east')");
    }

    void insert(String table, String partition, String values) throws Exception {
      sql("INSERT INTO " + qualified(table) + " PARTITION(ds=" + literal(partition) + ") VALUES " + values);
    }

    long version(String table) throws Exception {
      Long value = OdpsUtils.getLatestVersion(odps, TableIdentifier.of(project, schema, table));
      assertNotNull(value, "MaxCompute returned no table version");
      return value;
    }

    List<String> readback(String table, String partition) throws Exception {
      return readback(table, new PartitionSpec("ds=" + literal(partition)));
    }

    List<String> readback(String table, PartitionSpec partition) throws Exception {
      var tunnel = new TableTunnel(odps);
      if (tunnelEndpoint != null) tunnel.setEndpoint(tunnelEndpoint);
      var session = tunnel.createDownloadSession(project, schema, table, partition, false);
      long count = session.getRecordCount();
      if (count == 0) return List.of();
      var rows = new ArrayList<String>();
      try (var reader = session.openRecordReader(0, count)) {
        for (var row = reader.read(); row != null; row = reader.read()) {
          rows.add(row.getBigint(0) + ":" + row.getBigint(1));
        }
      }
      rows.sort(String::compareTo);
      return rows;
    }

    @Override
    public void close() throws Exception {
      Exception failure = null;
      while (!cleanup.isEmpty()) {
        try {
          cleanup.removeFirst().call();
        } catch (Exception dropFailure) {
          if (failure == null) failure = dropFailure;
          else failure.addSuppressed(dropFailure);
        }
      }
      if (failure != null) throw failure;
    }
  }

  private static String required(String key) {
    String value = System.getenv(key);
    if (value == null || value.isBlank()) throw new IllegalArgumentException("Set " + key);
    return value;
  }

  private static String identifier(String value) {
    if (!value.matches("[A-Za-z][A-Za-z0-9_]*")) {
      throw new IllegalArgumentException("MaxCompute project and schema must be SQL identifiers");
    }
    return value;
  }

  private static String endpoint(String value) {
    URI uri = URI.create(value);
    if (!("https".equalsIgnoreCase(uri.getScheme()) || "http".equalsIgnoreCase(uri.getScheme()))
        || uri.getHost() == null || uri.getUserInfo() != null || uri.getQuery() != null
        || uri.getFragment() != null) {
      throw new IllegalArgumentException("MaxCompute endpoint must be an HTTP or HTTPS service URL");
    }
    return value;
  }

  private static String literal(String value) {
    return "'" + value.replace("'", "''") + "'";
  }
}
