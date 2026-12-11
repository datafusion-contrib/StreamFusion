package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.compat.ListCollectors;

@org.junit.jupiter.api.extension.ExtendWith(tech.streamfusion.operator.CoalescingOff.class)
@org.junit.jupiter.api.parallel.Execution(org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD)
class StatefulSqlRescaleTest {
  private static final Map<String, Object> RESULTS = new TreeMap<>();

  @ParameterizedTest(name = "rescale-rocks={0}-typed-table={1}")
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  void groupedStateAcrossBothDirections(boolean rocks, boolean typedTable, @TempDir Path directory)
      throws Exception {
    groupedScenario(rocks, directory, false, false, typedTable);
  }

  @ParameterizedTest(name = "jvm-rescale-rocks={0}")
  @ValueSource(booleans = {false, true})
  @org.junit.jupiter.api.condition.EnabledIfSystemProperty(
      named = "streamfusion.experimental.jvmGroupAggregates",
      matches = "true")
  void jvmGroupedStateAcrossBothDirections(boolean rocks, @TempDir Path directory)
      throws Exception {
    groupedScenario(rocks, directory, true, false, false);
  }

  @ParameterizedTest(name = "jvm-savepoint-rescale-rocks={0}")
  @ValueSource(booleans = {false, true})
  @org.junit.jupiter.api.condition.EnabledIfSystemProperty(
      named = "streamfusion.experimental.jvmGroupAggregates",
      matches = "true")
  void jvmGroupedSavepointAcrossBothDirections(boolean rocks, @TempDir Path directory)
      throws Exception {
    groupedScenario(rocks, directory, true, true, false);
  }

  @ParameterizedTest(name = "typed-jvm-rescale-rocks={0}-savepoint={1}")
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  @org.junit.jupiter.api.condition.DisabledIfSystemProperty(
      named = "streamfusion.experimental.jvmGroupAggregates",
      matches = "false")
  void typedAndDistinctJvmStateAcrossBothDirections(
      boolean rocks, boolean savepoint, @TempDir Path directory) throws Exception {
    groupedScenario(rocks, directory, true, savepoint, false, true);
  }

  private void groupedScenario(
      boolean rocks, Path directory, boolean jvm, boolean savepoint, boolean typedTable)
      throws Exception {
    groupedScenario(rocks, directory, jvm, savepoint, typedTable, false);
  }

  private void groupedScenario(
      boolean rocks,
      Path directory,
      boolean jvm,
      boolean savepoint,
      boolean typedTable,
      boolean typedJvm)
      throws Exception {
    groupedScenario(rocks, directory, jvm, savepoint, typedTable, typedJvm, false);
  }

  @ParameterizedTest(name = "mini-jvm-rescale-rocks={0}-savepoint={1}")
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  @org.junit.jupiter.api.condition.DisabledIfSystemProperty(
      named = "streamfusion.experimental.jvmGroupAggregates",
      matches = "false")
  void miniBatchJvmStateAcrossBothDirections(
      boolean rocks, boolean savepoint, @TempDir Path directory) throws Exception {
    groupedScenario(rocks, directory, true, savepoint, false, false, true);
  }

  private void groupedScenario(
      boolean rocks,
      Path directory,
      boolean jvm,
      boolean savepoint,
      boolean typedTable,
      boolean typedJvm,
      boolean miniBatch)
      throws Exception {
    groupedScenario(rocks, directory, jvm, savepoint, typedTable, typedJvm, miniBatch, false);
  }

  @ParameterizedTest(name = "two-phase-jvm-rescale-rocks={0}-savepoint={1}")
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  @org.junit.jupiter.api.condition.DisabledIfSystemProperty(
      named = "streamfusion.experimental.jvmGroupAggregates",
      matches = "false")
  void twoPhaseJvmStateAcrossBothDirections(
      boolean rocks, boolean savepoint, @TempDir Path directory) throws Exception {
    groupedScenario(rocks, directory, true, savepoint, false, false, true, true);
  }

  private void groupedScenario(
      boolean rocks,
      Path directory,
      boolean jvm,
      boolean savepoint,
      boolean typedTable,
      boolean typedJvm,
      boolean miniBatch,
      boolean twoPhase)
      throws Exception {
    groupedScenario(
        rocks, directory, jvm, savepoint, typedTable, typedJvm, miniBatch, twoPhase, null);
  }

  @ParameterizedTest(name = "lag-rescale-rocks={0}")
  @ValueSource(booleans = {false, true})
  void lagHistoryAcrossBothDirections(boolean rocks, @TempDir Path directory) throws Exception {
    groupedScenario(rocks, directory, false, false, false, false, false, false, "LAG");
  }

  @ParameterizedTest(name = "jvm-over-rescale-rocks={0}-savepoint={1}-frame={2}")
  @CsvSource({
    "false,false,ROWS UNBOUNDED PRECEDING",
    "true,false,ROWS UNBOUNDED PRECEDING",
    "false,true,ROWS BETWEEN 2 PRECEDING AND CURRENT ROW",
    "true,true,ROWS BETWEEN 2 PRECEDING AND CURRENT ROW",
    "false,false,RANGE BETWEEN INTERVAL '1' SECOND PRECEDING AND CURRENT ROW",
    "true,true,RANGE UNBOUNDED PRECEDING",
    "false,false,pt:ROWS UNBOUNDED PRECEDING",
    "true,true,pt:ROWS UNBOUNDED PRECEDING",
    "false,true,pt:RANGE UNBOUNDED PRECEDING",
    "true,false,pt:RANGE UNBOUNDED PRECEDING",
    "false,false,pt:ROWS BETWEEN 2 PRECEDING AND CURRENT ROW",
    "true,true,pt:ROWS BETWEEN 2 PRECEDING AND CURRENT ROW"
  })
  void jvmOverFramesAndViewsAcrossBothDirections(
      boolean rocks, boolean savepoint, String frame, @TempDir Path directory) throws Exception {
    groupedScenario(rocks, directory, true, savepoint, false, false, false, false, frame);
  }

  private void groupedScenario(
      boolean rocks,
      Path directory,
      boolean jvm,
      boolean savepoint,
      boolean typedTable,
      boolean typedJvm,
      boolean miniBatch,
      boolean twoPhase,
      String overFrame)
      throws Exception {
    List<Row> input = new ArrayList<>();
    String text = "long-duplicate-é🙂".repeat(128);
    for (int k = 0; k < 128; k++) {
      input.add(Row.ofKind(RowKind.INSERT, k, new BigDecimal("1.25"), text));
      input.add(Row.ofKind(RowKind.INSERT, k, new BigDecimal("1.25"), text));
    }
    for (int k = 0; k < 128; k++) {
      input.add(Row.ofKind(RowKind.DELETE, k, new BigDecimal("1.25"), text));
      input.add(Row.ofKind(RowKind.INSERT, k, new BigDecimal("-0.50"), "other"));
    }
    for (int k = 0; k < 128; k++) {
      input.add(Row.ofKind(RowKind.DELETE, k, new BigDecimal("1.25"), text));
      input.add(Row.ofKind(RowKind.INSERT, k, null, "other"));
    }
    Map<String, Long> expected = new TreeMap<>();
    for (int k = 0; k < 128; k++)
      expected.put(k + (jvm ? "|0|2|[0]" + (typedJvm ? "|null" : "") : "|-0.50|1"), 1L);
    if (overFrame != null) {
      input.clear();
      expected.clear();
      for (int stage = 0; stage < 3; stage++)
        for (int k = 0; k < 128; k++)
          for (int peer = 0; peer < 2; peer++) {
            input.add(Row.of(k, new BigDecimal((stage + 1) * 1000), "key-" + k));
            if ("LAG".equals(overFrame)) {
              int rowsSeen = stage * 2 + peer;
              String textHistory = rowsSeen >= k % 3 ? "key-" + k : "null";
              String amountHistory = stage == 0 ? "null" : stage * 1000 + ".00";
              expected.merge(k + "|" + textHistory + "|" + amountHistory, 1L, Long::sum);
              continue;
            }
            String bounds = overFrame.replace("pt:", "");
            long count =
                (bounds.startsWith("ROWS UNBOUNDED")
                        || overFrame.startsWith("pt:") && bounds.contains("UNBOUNDED"))
                    ? stage * 2 + peer + 1
                    : bounds.startsWith("ROWS")
                        ? Math.min(3, stage * 2 + peer + 1)
                        : bounds.contains("UNBOUNDED")
                            ? (stage + 1) * 2
                            : Math.min(4, (stage + 1) * 2);
            expected.merge(
                k
                    + "|"
                    + (k * count)
                    + "|"
                    + count
                    + "|"
                    + java.util.Collections.nCopies((int) count, (long) k),
                1L,
                Long::sum);
          }
    }
    String backend = rocks ? "tech.streamfusion.state.RocksDBNativeStateBackendFactory" : "hashmap";
    Map<String, Object> report = new java.util.LinkedHashMap<>();
    List<Map<String, Object>> stageEvidence = new ArrayList<>();
    report.put("passed", false);
    report.put("backend", backend);
    report.put("typedTableFunction", typedTable);
    report.put("checkpointIntervalMs", typedTable ? 1000 : 50);
    report.put("parallelisms", List.of(1, 3, 2));
    report.put("maxParallelism", 128);
    report.put("sourceOffsets", List.of(256, 512, 768));
    report.put("physicalBatchRows", 5);
    report.put("logicalMiniBatchRows", jvm && !miniBatch ? 0 : 3);
    report.put("jvmAggregate", jvm);
    report.put("typedJvmAggregate", typedJvm);
    report.put("twoPhaseJvmAggregate", twoPhase);
    report.put("jvmOverFrame", overFrame);
    report.put("snapshotFormat", savepoint ? "CANONICAL savepoint" : "externalized checkpoint");
    report.put("stages", stageEvidence);
    RESULTS.put(
        (jvm ? "jvm-" : "")
            + (savepoint ? "savepoint-" : "")
            + (rocks ? "rocksdb" : "memory")
            + (typedTable ? "-typed-table" : "")
            + (typedJvm ? "-typed-distinct" : "")
            + (miniBatch ? "-mini-batch" : "")
            + (twoPhase ? "-two-phase" : "")
            + (overFrame == null ? "" : "-over-" + overFrame),
        report);
    try {
      var reference =
          runStage(
              backend,
              input,
              1,
              directory.resolve("host-checkpoints"),
              directory.resolve("host-output"),
              null,
              false,
              jvm,
              false,
              typedTable,
              typedJvm,
              miniBatch,
              twoPhase,
              expected,
              overFrame);
      report.put("reference", reference.evidence());
      List<Stage> stages = new ArrayList<>();
      Path restore = null;
      int[] parallelisms = {1, 3, 2};
      for (int i = 0; i < 3; i++) {
        var stage =
            runStage(
                backend,
                input.subList(0, (i + 1) * 256),
                parallelisms[i],
                directory.resolve("native-checkpoints-" + i),
                directory.resolve("native-output"),
                restore,
                true,
                jvm,
                savepoint,
                typedTable,
                typedJvm,
                miniBatch,
                twoPhase,
                i == 2 ? expected : null,
                overFrame);
        stages.add(stage);
        stageEvidence.add(stage.evidence());
        restore = stage.checkpoint();
        assertEquals(
            i == 0 ? List.of() : List.of(i * 256), stage.recovery().get(0).get("restoredOffsets"));
        assertEquals(
            stages.get(0).operatorIds(), stage.operatorIds(), "operator identities changed");
        assertEquals(reference.evidence().get("resultTypes"), stage.evidence().get("resultTypes"));
      }
      var actual = materialized(directory.resolve("native-output"));
      assertEquals(expected, materialized(directory.resolve("host-output")));
      assertEquals(expected, actual);
      report.put("materializedResultsEqual", true);
      report.put("passed", true);
    } catch (Exception | AssertionError failure) {
      report.put("failure", failure.toString());
      throw failure;
    }
  }

  private static final class Stage {
    private final Path checkpoint;
    private final List<Map<String, Object>> recovery;
    private final List<String> operatorIds;
    private final Map<String, Object> evidence;

    private Stage(
        Path checkpoint,
        List<Map<String, Object>> recovery,
        List<String> operatorIds,
        Map<String, Object> evidence) {
      this.checkpoint = checkpoint;
      this.recovery = recovery;
      this.operatorIds = operatorIds;
      this.evidence = evidence;
    }

    public Path checkpoint() {
      return checkpoint;
    }

    public List<Map<String, Object>> recovery() {
      return recovery;
    }

    public List<String> operatorIds() {
      return operatorIds;
    }

    public Map<String, Object> evidence() {
      return evidence;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) return true;
      if (other == null || getClass() != other.getClass()) return false;
      Stage that = (Stage) other;
      return java.util.Objects.equals(checkpoint, that.checkpoint)
          && java.util.Objects.equals(recovery, that.recovery)
          && java.util.Objects.equals(operatorIds, that.operatorIds)
          && java.util.Objects.equals(evidence, that.evidence);
    }

    @Override
    public int hashCode() {
      int result = 0;
      result = 31 * result + java.util.Objects.hashCode(checkpoint);
      result = 31 * result + java.util.Objects.hashCode(recovery);
      result = 31 * result + java.util.Objects.hashCode(operatorIds);
      result = 31 * result + java.util.Objects.hashCode(evidence);
      return result;
    }

    @Override
    public String toString() {
      return "Stage[checkpoint="
          + checkpoint
          + ", recovery="
          + recovery
          + ", operatorIds="
          + operatorIds
          + ", evidence="
          + evidence
          + "]";
    }
  }

  private static Stage runStage(
      String backend,
      List<Row> input,
      int parallelism,
      Path checkpoints,
      Path output,
      Path restore,
      boolean nativeRun,
      boolean jvm,
      boolean savepoint,
      boolean typedTable,
      boolean typedJvm,
      boolean miniBatch,
      boolean twoPhase,
      Map<String, Long> expected,
      String overFrame)
      throws Exception {
    var type =
        Types.ROW_NAMED(
            new String[] {"k", "amount", "text_value"}, Types.INT, Types.BIG_DEC, Types.STRING);
    boolean lag = "LAG".equals(overFrame);
    var schemaBuilder =
        Schema.newBuilder()
            .column("k", DataTypes.INT())
            .column("amount", DataTypes.DECIMAL(20, 2))
            .column("text_value", DataTypes.STRING());
    if (overFrame != null)
      schemaBuilder
          .columnByExpression("rt", "TO_TIMESTAMP_LTZ(CAST(amount AS BIGINT),3)")
          .watermark("rt", "SOURCE_WATERMARK()");
    if (lag || overFrame != null && overFrame.startsWith("pt:"))
      schemaBuilder.columnByExpression("pt", "PROCTIME()");
    var schema = schemaBuilder.build();
    try (var recovery =
        new PortableSqlRecovery(backend, input, type, schema, overFrame == null)
            .withExecutionMetrics()
            .holdAfterInput()
            .withRescaleDeployment(parallelism, checkpoints, restore)) {
      if (!lag && overFrame != null)
        recovery.withWatermarks(Map.of(256, 999L, 512, 1999L, 768, 3000L));
      var table = (StreamTableEnvironment) recovery.uninterrupted();
      if (typedTable) recovery.executionEnvironment().enableCheckpointing(1000);
      table.getConfig().set("streamfusion.transpose.batchRows", "5");
      table.getConfig().set("table.exec.mini-batch.enabled", Boolean.toString(!lag && (!jvm || miniBatch)));
      table.getConfig().set("table.exec.mini-batch.size", "3");
      table.getConfig().set("table.exec.mini-batch.allow-latency", "1 h");
      if (twoPhase) table.getConfig().set("table.optimizer.agg-phase-strategy", "TWO_PHASE");
      if (jvm) {
        table.createTemporarySystemFunction("test_aggregate", new PortableSqlFixtures.Sum());
        table.createTemporarySystemFunction(
            "view_aggregate",
            twoPhase
                ? new FlinkJvmTwoPhaseSqlHarnessTest.SignedViewAggregate()
                : new FlinkJvmAggregateSqlHarnessTest.ViewAggregate());
      }
      if (nativeRun) tech.streamfusion.planner.NativePlanner.install(table);
      String sql =
          jvm
              ? "SELECT k, test_aggregate(CAST(amount AS BIGINT)), COUNT(text_value),"
                  + " view_aggregate(CAST(amount AS BIGINT)) FROM recovery_input GROUP BY k"
              : "SELECT k, SUM(amount), COUNT(DISTINCT text_value) FROM recovery_input GROUP BY k";
      if (twoPhase)
        sql =
            sql.replace("test_aggregate(CAST", "test_aggregate(DISTINCT CAST")
                .replace(
                    "view_aggregate(CAST(amount AS BIGINT))",
                    "view_aggregate(DISTINCT CAST(amount AS BIGINT)) FILTER (WHERE amount IS NOT"
                        + " NULL)");
      if (typedJvm) {
        FlinkTypedJvmAggregateSqlHarnessTest.register(table, DataTypes.DECIMAL(20, 2));
        sql =
            "SELECT k, test_aggregate(DISTINCT CAST(amount AS BIGINT))"
                + " FILTER (WHERE amount IS NOT NULL), COUNT(text_value),"
                + " view_aggregate(DISTINCT CAST(amount AS BIGINT)), remember(amount)"
                + " FROM recovery_input GROUP BY k";
      }
      if (typedTable) {
        table.createTemporarySystemFunction(
            "typed_rows",
            new FlinkTypedTableFunctionSqlHarnessTest.TypedRows(DataTypes.DECIMAL(20, 2)));
        sql =
            "SELECT s.k, SUM(t.v), COUNT(DISTINCT s.text_value) FROM recovery_input s, LATERAL"
                + " TABLE(typed_rows(2, s.amount)) AS t(v, pos) WHERE t.pos = 0 GROUP BY s.k";
      }
      if (lag) {
        sql = "SELECT k, LAG(text_value, MOD(k, 3)) OVER w, LAG(amount, 2) OVER w "
            + "FROM recovery_input WINDOW w AS (PARTITION BY k ORDER BY pt)";
      } else if (overFrame != null)
        sql =
            "SELECT k,test_aggregate(CAST(k AS BIGINT)) OVER w,COUNT(text_value) OVER"
                + " w,view_aggregate(CAST(k AS BIGINT)) OVER w FROM recovery_input WINDOW w AS"
                + " (PARTITION BY k ORDER BY "
                + (overFrame.startsWith("pt:") ? "pt " : "rt ")
                + overFrame.replace("pt:", "")
                + ")";
      var query = table.sqlQuery(sql);
      String plan = query.explain();
      String operatorPrefix = lag ? "NativeOverAggregate" : overFrame != null
              ? "NativeJvmOver"
              : twoPhase
                  ? "NativeJvmTwoPhaseGroup"
                  : jvm ? "NativeJvmGroup" : "NativeColumnarGroupAggregate";
      if (nativeRun) assertTrue(plan.contains(operatorPrefix), plan);
      if (nativeRun && typedTable) assertTrue(plan.contains("NativeTableFunction"), plan);
      var rows = table.toChangelogStream(query);
      int index = 0;
      for (var transformation : rows.getTransformation().getTransitivePredecessors()) {
        if (!"portable-recovery-source".equals(transformation.getUid()))
          transformation.setUid("rescale-sql-" + index);
        index++;
      }
      var encoded =
          rows.map(
                  row ->
                      row.getKind().shortString()
                          + "|"
                          + row.getField(0)
                          + "|"
                          + row.getField(1)
                          + "|"
                          + row.getField(2)
                          + (jvm ? "|" + row.getField(3) : "")
                          + (typedJvm ? "|" + row.getField(4) : ""))
              .returns(Types.STRING)
              .uid("rescale-encode");
      tech.streamfusion.compat.CheckpointFileSink.attach(encoded, output, "rescale-output");
      var env = recovery.executionEnvironment();
      var graph = env.getStreamGraph();
      var hashes =
          new org.apache.flink.streaming.api.graph.StreamGraphHasherV2()
              .traverseStreamGraphAndGenerateHashes(graph);
      List<String> ids =
          hashes.values().stream()
              .map(OperatorID::new)
              .map(Object::toString)
              .sorted()
              .collect(ListCollectors.toList());
      List<OperatorID> aggregateIds =
          graph.getStreamNodes().stream()
              .filter(
                  n ->
                      n.getOperatorName()
                          .contains(
                              lag ? "NativeOverAggExecNode" : twoPhase ? "NativeJvmGlobalGroup"
                                  : overFrame == null && !jvm ? "NativeColumnarGroupAggExecNode"
                                  : operatorPrefix))
              .map(n -> new OperatorID(hashes.get(n.getId())))
              .collect(ListCollectors.toList());
      if (nativeRun) assertEquals(1, aggregateIds.size(), graph.getStreamNodes().toString());
      var client = env.executeAsync(graph);
      Path triggeredSavepoint = null;
      try {
        recovery.awaitCompletedInput();
        if (savepoint) {
          String location =
              client
                  .triggerSavepoint(
                      checkpoints.resolve("savepoints").toUri().toString(),
                      org.apache.flink.core.execution.SavepointFormatType.CANONICAL)
                  .get(60, TimeUnit.SECONDS);
          triggeredSavepoint = Path.of(java.net.URI.create(location));
          assertTrue(Files.isRegularFile(triggeredSavepoint.resolve("_metadata")));
        }
        if (nativeRun) {
          if (twoPhase) FlinkJvmTwoPhaseSqlHarnessTest.assertPhases(recovery.nativeExecution());
          else RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), operatorPrefix);
        } else assertTrue(recovery.nativeExecution().isEmpty());
        if (nativeRun && typedTable)
          RecoveryExecutionMetrics.assertConsumed(
              recovery.nativeExecution(), "NativeTableFunction");
        if (nativeRun && miniBatch) {
          assertTrue(recovery.counterValue("jvmMiniBatchRows") > 0);
          assertTrue(recovery.counterValue("jvmMiniBatchBundles") > 0);
        }
        if (expected != null) {
          long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
          while (!expected.equals(materialized(output)) && System.nanoTime() < deadline)
            Thread.sleep(10);
          assertEquals(expected, materialized(output), "committed result files");
        }
      } finally {
        client.cancel().get(30, TimeUnit.SECONDS);
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        var status = client.getJobStatus().get(10, TimeUnit.SECONDS);
        while (!status.isGloballyTerminalState() && System.nanoTime() < deadline) {
          Thread.sleep(10);
          status = client.getJobStatus().get(10, TimeUnit.SECONDS);
        }
        assertEquals(org.apache.flink.api.common.JobStatus.CANCELED, status);
      }
      assertEquals(0, recovery.observations().get(0).get("activeSources"));
      SharedFlinkCluster.assertNativeMemoryReleased("rescale-stage-" + parallelism);
      Path checkpoint = triggeredSavepoint;
      if (checkpoint == null) {
        try (var paths = Files.walk(checkpoints)) {
          checkpoint =
              paths
                  .filter(p -> p.getFileName().toString().equals("_metadata"))
                  .map(Path::getParent)
                  .max(
                      java.util.Comparator.comparingLong(
                          p -> Long.parseLong(p.getFileName().toString().substring(4))))
                  .orElseThrow();
        }
      }
      var metadata =
          org.apache.flink.test.util.TestUtils.loadCheckpointMetadata(checkpoint.toString());
      List<String> ranges = new ArrayList<>();
      if (metadata.getCheckpointProperties() != null)
        assertEquals(savepoint, metadata.getCheckpointProperties().isSavepoint());
      if (nativeRun) {
        var aggregate =
            metadata.getOperatorStates().stream()
                .filter(s -> aggregateIds.contains(s.getOperatorID()))
                .findFirst()
                .orElseThrow();
        assertEquals(parallelism, aggregate.getParallelism());
        assertEquals(128, aggregate.getMaxParallelism());
        assertEquals(parallelism, aggregate.getSubtaskStates().size());
        for (var entry : aggregate.getSubtaskStates().entrySet()) {
          var state = entry.getValue();
          assertFalse(
              state.getManagedKeyedState().isEmpty(), "aggregate has no checkpointed keyed state");
          var expectedRange =
              org.apache.flink.runtime.state.KeyGroupRangeAssignment
                  .computeKeyGroupRangeForOperatorIndex(128, parallelism, entry.getKey());
          var owned = new java.util.TreeSet<Integer>();
          for (var handle : state.getManagedKeyedState()) {
            assertTrue(handle.getStateSize() > 0, "empty native state handle");
            handle.getKeyGroupRange().forEach(owned::add);
            ranges.add(entry.getKey() + ":" + handle.getKeyGroupRange());
          }
          var expectedGroups = new java.util.TreeSet<Integer>();
          expectedRange.forEach(expectedGroups::add);
          assertEquals(expectedGroups, owned, "checkpoint key-group ownership");
        }
      }
      Map<String, Object> evidence =
          Map.of(
              "snapshotFormat",
              savepoint ? "CANONICAL savepoint" : "externalized checkpoint",
              "parallelism",
              parallelism,
              "sourceOffset",
              input.size(),
              "recovery",
              recovery.observations(),
              "operatorIds",
              ids,
              "nativeExecution",
              recovery.nativeExecution(),
              "keyGroupRanges",
              ranges,
              "plan",
              plan,
              "resultTypes",
              query.getResolvedSchema().getColumnDataTypes().stream()
                  .map(Object::toString)
                  .collect(ListCollectors.toList()),
              "cleanup",
              Map.of(
                  "taskReservedBytes",
                  tech.streamfusion.operator.TaskOffHeapMemory.reservedBytes(),
                  "arrowAllocatedBytes",
                  tech.streamfusion.operator.NativeAllocator.SHARED.getAllocatedMemory(),
                  "liveNativeHandles",
                  NativeExtensionLoader.liveNativeHandles()));
      return new Stage(checkpoint, recovery.observations(), ids, evidence);
    }
  }

  private static Map<String, Long> materialized(Path directory) throws Exception {
    Map<String, Long> rows = new TreeMap<>();
    if (!Files.exists(directory)) return rows;
    Files.walkFileTree(directory, committedOutputReader(rows));
    rows.values().removeIf(count -> count == 0);
    return rows;
  }

  private static SimpleFileVisitor<Path> committedOutputReader(Map<String, Long> rows) {
    return new SimpleFileVisitor<>() {
      @Override
      public FileVisitResult visitFile(Path path, BasicFileAttributes attributes)
          throws IOException {
        if (attributes.isRegularFile() && !path.getFileName().toString().startsWith(".")) {
          for (String line : Files.readAllLines(path)) {
            int separator = line.indexOf('|');
            String kind = line.substring(0, separator);
            rows.merge(
                line.substring(separator + 1),
                kind.equals("+I") || kind.equals("+U") ? 1L : -1L,
                Long::sum);
          }
        }
        return FileVisitResult.CONTINUE;
      }

      @Override
      public FileVisitResult visitFileFailed(Path path, IOException failure) throws IOException {
        String name = path.getFileName().toString();
        if (failure instanceof NoSuchFileException
            && name.startsWith(".part-")
            && name.contains(".inprogress.")) {
          return FileVisitResult.CONTINUE;
        }
        throw failure;
      }
    };
  }

  @org.junit.jupiter.api.Test
  void outputTraversalOnlyIgnoresMissingInProgressParts(@TempDir Path directory) throws Exception {
    var reader = committedOutputReader(new TreeMap<>());
    Path temporary = directory.resolve(".part-writer-0.inprogress.checkpoint");
    assertEquals(
        FileVisitResult.CONTINUE,
        reader.visitFileFailed(temporary, new NoSuchFileException(temporary.toString())));
    var committedFailure = new NoSuchFileException(directory.resolve("part-writer-0").toString());
    assertSame(
        committedFailure,
        assertThrows(
            IOException.class,
            () -> reader.visitFileFailed(directory.resolve("part-writer-0"), committedFailure)));
    var accessFailure = new java.nio.file.AccessDeniedException(temporary.toString());
    assertSame(
        accessFailure,
        assertThrows(IOException.class, () -> reader.visitFileFailed(temporary, accessFailure)));

    Path bucket = Files.createDirectories(directory.resolve("bucket"));
    Files.writeString(bucket.resolve("part-0"), "+I|value\n+U|other\n");
    Files.writeString(bucket.resolve("part-1"), "-D|value\n+I|kept\n");
    Files.writeString(temporary, "uncommitted bytes must not be read");
    assertEquals(Map.of("other", 1L, "kept", 1L), materialized(directory));
  }

  @org.junit.jupiter.api.AfterAll
  static void writeEvidence() throws Exception {
    Path output = Path.of("target", "sql-audit", "stateful-rescale.json");
    Files.createDirectories(output.getParent());
    new com.fasterxml.jackson.databind.ObjectMapper()
        .writerWithDefaultPrettyPrinter()
        .writeValue(output.toFile(), RESULTS);
  }
}
