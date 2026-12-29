package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.paimon.fileindex.FileIndexPredicate;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PaimonIndexedBatchSqlTest {
  @TempDir Path directory;

  @ParameterizedTest
  @ValueSource(strings = {"0 b", "1 mb"})
  void bitmapIndexesKeepTheirRowPositionsAcrossNativeFilesAndCommits(String threshold)
      throws Exception {
    var config = config();
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      metrics.setAsContext(config, 2, 256L << 20);
      var stock = environment(config, false);
      stock.executeSql(output("input", ""));
      for (String name : List.of("stock_copy", "native_copy"))
        stock.executeSql(output(name, ",'target-file-size'='16 kb',"
            + "'file-index.bitmap.columns'='comparison_id,attempt',"
            + "'file-index.in-manifest-threshold'='" + threshold + "'"));
      stock.executeSql("CREATE TEMPORARY TABLE seq(id BIGINT NOT NULL) WITH ('connector'='datagen',"
          + "'number-of-rows'='6000','fields.id.kind'='sequence','fields.id.start'='0','fields.id.end'='5999')");
      stock.executeSql("INSERT INTO input SELECT "
          + "CASE WHEN MOD(id,17)=0 THEN CAST(NULL AS BIGINT) ELSE MOD(id,11) END,"
          + "CASE WHEN MOD(id,13)=0 THEN CAST(NULL AS INT) ELSE CAST(MOD(id,3) AS INT) END,"
          + "CASE WHEN MOD(id,19)=0 THEN CAST(NULL AS STRING) WHEN MOD(id,23)=0 THEN '' "
          + "ELSE CONCAT(CAST(id AS STRING),REPEAT('x',64)) END,CAST(MOD(id,2) AS INT) FROM seq").await();
      var nativeEnv = environment(config, true);
      String query = "SELECT comparison_id,attempt+1,details,p FROM input";
      for (int commit = 0; commit < 2; commit++) {
        stock.executeSql("INSERT INTO stock_copy " + query).await();
        String insert = "INSERT INTO native_copy " + query;
        String plan = nativeEnv.explainSql(insert);
        assertTrue(plan.contains("NativeCalc"),
            () -> tech.streamfusion.planner.NativePlanner.explain(nativeEnv, insert));
        assertFalse(plan.contains("NativeConnectorSink"), plan);
        var result = nativeEnv.executeSql(insert);
        await(result);
        String job = result.getJobClient().orElseThrow().getJobID().toString();
        assertTrue(metrics.recordsIn(job, "NativeCalc") > 0, plan);
        assertEquals(sorted(stock.executeSql("SELECT * FROM stock_copy")),
            sorted(stock.executeSql("SELECT * FROM native_copy")));
        PaimonBatchSqlTest.assertEncoder(table("native_copy"), true);
        assertIndexes(table("native_copy"), threshold.equals("1 mb"), true);
      }
      assertFalse(table("native_copy").options().containsKey(
          tech.streamfusion.paimon.NativePaimonParquetFormat.BATCH_ROW_ENCODING));
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void reconciliationKeepsNativeDeduplicationJoinAndAggregationWithIndexedOutput()
      throws Exception {
    var config = config();
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      metrics.setAsContext(config, 2, 256L << 20);
      var stock = environment(config, false);
      for (String name : List.of("left_input", "right_input"))
        stock.executeSql("CREATE TABLE " + name + " (comparison_id BIGINT, k STRING,"
            + "p INT NOT NULL, amount DECIMAL(12,2)) PARTITIONED BY(p) "
            + "WITH ('bucket'='-1','write-only'='true')");
      stock.executeSql("INSERT INTO left_input VALUES "
          + "(1,CAST(NULL AS STRING),0,10.00),(1,CAST(NULL AS STRING),0,10.00),(2,'',0,20.00),"
          + "(3,'abc',1,30.00),(4,'left-only',1,40.00)").await();
      stock.executeSql("INSERT INTO right_input VALUES "
          + "(1,CAST(NULL AS STRING),0,11.00),(2,'',0,20.00),(5,'right-only',1,50.00)").await();
      for (String name : List.of("stock_copy", "native_copy"))
        stock.executeSql(output(name, ",'file-index.bitmap.columns'='comparison_id,attempt'"));
      var nativeEnv = environment(config, true);
      String query = "SELECT COALESCE(l.comparison_id,r.comparison_id),1,"
          + "CAST(SUM(COALESCE(l.amount,0)-COALESCE(r.amount,0)) AS STRING),COALESCE(l.p,r.p) "
          + "FROM (SELECT DISTINCT * FROM left_input) l FULL OUTER JOIN "
          + "(SELECT DISTINCT * FROM right_input) r ON "
          + "l.comparison_id IS NOT DISTINCT FROM r.comparison_id "
          + "AND l.k IS NOT DISTINCT FROM r.k AND l.p IS NOT DISTINCT FROM r.p "
          + "GROUP BY COALESCE(l.comparison_id,r.comparison_id),COALESCE(l.p,r.p)";
      stock.executeSql("INSERT INTO stock_copy " + query).await();
      String insert = "INSERT INTO native_copy " + query;
      String plan = nativeEnv.explainSql(insert);
      assertTrue(plan.contains("NativeJoin"),
          () -> tech.streamfusion.planner.NativePlanner.explain(nativeEnv, insert));
      assertTrue(plan.contains("NativeAggregate"), plan);
      var result = nativeEnv.executeSql(insert);
      await(result);
      String job = result.getJobClient().orElseThrow().getJobID().toString();
      assertTrue(metrics.recordsIn(job, "NativeJoin") > 0, plan);
      assertTrue(metrics.recordsIn(job, "NativeAggregate") > 0, plan);
      var expected = sorted(stock.executeSql("SELECT * FROM stock_copy"));
      assertEquals(5, expected.size());
      assertEquals(expected, sorted(stock.executeSql("SELECT * FROM native_copy")));
      PaimonBatchSqlTest.assertEncoder(table("native_copy"), true);
      assertIndexes(table("native_copy"), null, false);
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"'file-index.bloom-filter.columns'='comparison_id'",
      "'file-index.bitmap.columns'='details'"})
  void unqualifiedIndexesRetainStockEncoding(String index) throws Exception {
    var config = config();
    var stock = environment(config, false);
    stock.executeSql(output("native_copy", "," + index));
    environment(config, true).executeSql("INSERT INTO native_copy VALUES "
        + "(1,1,'a',0),(CAST(NULL AS BIGINT),CAST(NULL AS INT),'',0)").await();
    assertEquals(2, sorted(stock.executeSql("SELECT * FROM native_copy")).size());
    PaimonBatchSqlTest.assertEncoder(table("native_copy"), false);
  }

  @Test
  void indexedFilesCommitOnlyTheSuccessfulBatchAttempt() throws Exception {
    var config = config();
    config.setString("parallelism.default", "1");
    config.setString("table.exec.resource.default-parallelism", "1");
    config.setString("restart-strategy.type", "fixed-delay");
    config.setString("restart-strategy.fixed-delay.attempts", "1");
    config.setString("restart-strategy.fixed-delay.delay", "1 ms");
    FailOnce.FAILED.set(false);
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      metrics.setAsContext(config, 1, 256L << 20);
      var stock = environment(config, false);
      stock.executeSql(output("input", ""));
      stock.executeSql(output("native_copy", ",'target-file-size'='16 kb',"
          + "'file-index.bitmap.columns'='comparison_id,attempt'"));
      stock.executeSql("CREATE TEMPORARY TABLE seq(id BIGINT NOT NULL) WITH ('connector'='datagen',"
          + "'number-of-rows'='5000','fields.id.kind'='sequence','fields.id.start'='0','fields.id.end'='4999')");
      stock.executeSql("INSERT INTO input SELECT id,CAST(MOD(id,3) AS INT),"
          + "CONCAT(CAST(id AS STRING),REPEAT('x',64)),0 FROM seq").await();
      var nativeEnv = environment(config, true);
      nativeEnv.createTemporarySystemFunction("indexed_fail_once", FailOnce.class);
      await(nativeEnv.executeSql("INSERT INTO native_copy SELECT "
          + "indexed_fail_once(comparison_id),attempt,details,p FROM input"));
      assertTrue(FailOnce.FAILED.get());
      assertTrue(metrics.attempts("Source: NativePaimonBatchSource").contains("1"));
      assertEquals(sorted(stock.executeSql("SELECT * FROM input")),
          sorted(stock.executeSql("SELECT * FROM native_copy")));
      PaimonBatchSqlTest.assertEncoder(table("native_copy"), true);
      assertIndexes(table("native_copy"), null, true);
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  public static final class FailOnce extends org.apache.flink.table.functions.ScalarFunction {
    private static final java.util.concurrent.atomic.AtomicBoolean FAILED =
        new java.util.concurrent.atomic.AtomicBoolean();

    public Long eval(Long value) {
      if (value != null && value == 3000L && FAILED.compareAndSet(false, true))
        throw new IllegalStateException("retry indexed batch output");
      return value;
    }
  }

  private static Configuration config() {
    var config = new Configuration();
    config.setString("parallelism.default", "2");
    config.setString("table.exec.resource.default-parallelism", "2");
    config.setString("execution.batch.adaptive.auto-parallelism.enabled", "false");
    config.setString("table.optimizer.join.broadcast-threshold", "-1");
    config.setString("table.optimizer.range-sort.enabled", "false");
    return config;
  }

  private TableEnvironment environment(Configuration config, boolean nativeExecution)
      throws Exception {
    var options = new Configuration(config);
    options.setString("streamfusion.native.enabled", Boolean.toString(nativeExecution));
    var env = NativePlannerTestEnvironment.createBatch(options);
    env.executeSql("CREATE CATALOG p WITH ('type'='paimon','warehouse'='" + directory.toUri() + "')");
    env.executeSql("USE CATALOG p");
    return env;
  }

  private static String output(String name, String options) {
    return "CREATE TABLE " + name + " (comparison_id BIGINT,attempt INT,details STRING,p INT NOT NULL)"
        + " PARTITIONED BY(p) WITH ('bucket'='-1','write-only'='true'" + options + ")";
  }

  private FileStoreTable table(String name) {
    return org.apache.paimon.table.FileStoreTableFactory.create(
        org.apache.paimon.fs.local.LocalFileIO.create(),
        new org.apache.paimon.fs.Path(directory.resolve("default.db/" + name).toUri()));
  }

  private static void assertIndexes(FileStoreTable table, Boolean embedded, boolean rolled)
      throws Exception {
    var builder = new PredicateBuilder(table.rowType());
    var predicates = List.of(builder.equal(0, 2L), builder.equal(1, 2),
        builder.isNull(0), builder.isNull(1));
    int files = 0;
    for (var split : table.newReadBuilder().newScan().plan().splits()) {
      var data = (DataSplit) split;
      for (var file : data.dataFiles()) {
        files++;
        var single = DataSplit.builder().withSnapshot(data.snapshotId())
            .withPartition(data.partition()).withBucket(data.bucket())
            .withBucketPath(data.bucketPath()).withDataFiles(List.of(file)).build();
        var expected = List.of(new BitSet(), new BitSet(), new BitSet(), new BitSet());
        int offset = 0;
        try (var reader = table.newReadBuilder().newRead().createReader(single)) {
          org.apache.paimon.reader.RecordReader.RecordIterator<org.apache.paimon.data.InternalRow> batch;
          while ((batch = reader.readBatch()) != null) {
            try {
              org.apache.paimon.data.InternalRow row;
              while ((row = batch.next()) != null) {
                if (!row.isNullAt(0) && row.getLong(0) == 2L) expected.get(0).set(offset);
                if (!row.isNullAt(1) && row.getInt(1) == 2) expected.get(1).set(offset);
                if (row.isNullAt(0)) expected.get(2).set(offset);
                if (row.isNullAt(1)) expected.get(3).set(offset);
                offset++;
              }
            } finally {
              batch.releaseBatch();
            }
          }
        }
        assertEquals(file.rowCount(), offset);
        if (embedded != null) assertEquals(embedded, file.embeddedIndex() != null);
        try (var index = index(table, data, file)) {
          for (int p = 0; p < predicates.size(); p++) {
            var actual = assertInstanceOf(BitmapIndexResult.class, index.evaluate(predicates.get(p)));
            var bitmap = actual.get();
            assertEquals(expected.get(p).cardinality(), bitmap.getCardinality());
            for (int row = 0; row < offset; row++)
              assertEquals(expected.get(p).get(row), bitmap.contains(row));
          }
        }
      }
    }
    assertTrue(files > (rolled ? 2 : 0), "Expected committed files and file rolling");
  }

  private static FileIndexPredicate index(FileStoreTable table, DataSplit split, DataFileMeta file)
      throws Exception {
    if (file.embeddedIndex() != null) return new FileIndexPredicate(file.embeddedIndex(), table.rowType());
    var names = file.extraFiles().stream().filter(name -> name.endsWith(".index"))
        .collect(java.util.stream.Collectors.toList());
    assertEquals(1, names.size(), "Expected a committed bitmap index artifact");
    return new FileIndexPredicate(new org.apache.paimon.fs.Path(split.bucketPath(), names.get(0)),
        table.fileIO(), table.rowType());
  }

  private static void await(TableResult result) throws Exception {
    result.await();
    result.getJobClient().orElseThrow().getJobExecutionResult().get();
  }

  private static List<String> sorted(TableResult result) throws Exception {
    var rows = new ArrayList<String>();
    try (var iterator = result.collect()) {
      while (iterator.hasNext()) rows.add(iterator.next().toString());
    }
    rows.sort(String::compareTo);
    return rows;
  }
}
