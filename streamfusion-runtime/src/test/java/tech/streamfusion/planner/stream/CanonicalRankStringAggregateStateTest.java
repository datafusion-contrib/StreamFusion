package tech.streamfusion.planner.stream;

import static org.junit.jupiter.api.Assertions.*;
import static tech.streamfusion.planner.stream.CanonicalGroupArithmeticInitializationTest.*;
import static tech.streamfusion.planner.stream.GroupAggregateStockTestFixture.field;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Stream;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.operators.*;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.data.*;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.aggregate.GroupAggFunction;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.*;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.operator.*;
import tech.streamfusion.state.*;

class CanonicalRankStringAggregateStateTest {
  @TempDir Path files;

  static Stream<Arguments> cases() {
    return Stream.of(false, true)
        .flatMap(rocks -> Stream.of(false, true).map(first -> Arguments.of(rocks, first)));
  }

  @ParameterizedTest
  @MethodSource("cases")
  void rankMultisetsAndSharedDistinctSurviveRepeatedStockSwitches(boolean rocks, boolean first)
      throws Exception {
    Files.writeString(files.resolve("rows.json"), "{\"k\":1,\"v\":1,\"s\":\"unused\"}\n");
    var steps =
        List.of(
            row(1, "\uE000", RowKind.INSERT),
            row(1, "\uD83D\uDE00", RowKind.INSERT),
            row(1, "\uE000", RowKind.UPDATE_BEFORE),
            row(1, "", RowKind.UPDATE_AFTER),
            row(1, "\uD83D\uDE00", RowKind.UPDATE_BEFORE),
            row(1, "", RowKind.UPDATE_AFTER),
            row(1, "", RowKind.UPDATE_BEFORE),
            row(1, "z", RowKind.UPDATE_AFTER),
            row(2, null, RowKind.INSERT),
            row(2, "", RowKind.INSERT),
            row(1, "", RowKind.UPDATE_BEFORE),
            row(1, null, RowKind.UPDATE_AFTER));
    try (var reference = new Fixture(rocks)) {
      reference.harness.open();
      org.apache.flink.runtime.checkpoint.OperatorSubtaskState saved = null;
      for (int stage = 0; stage < 3; stage++) {
        boolean nativeStage = (stage % 2 == 0) == first;
        try (var fixture = new Fixture(rocks);
            var nativeHarness = fixture.nativeHarness()) {
          var receiver = nativeStage ? nativeHarness : fixture.harness;
          if (saved != null) receiver.initializeState(saved);
          receiver.open();
          if (nativeStage)
            ((TypedGroupStockFixture.Direct) nativeHarness.getOperator()).assertStorage(rocks);
          for (int index = stage * 4; index < (stage + 1) * 4; index++) {
            var expected = reference.step(steps.get(index));
            var actual =
                nativeStage
                    ? nativeStep(
                        nativeHarness,
                        steps.get(index),
                        index,
                        fixture.outputType,
                        fixture.inputType)
                    : fixture.step(steps.get(index));
            assertEquals(expected, actual, "stage=" + stage + ",step=" + index);
          }
          saved = snapshot(receiver);
          try (var restored = new Fixture(rocks)) {
            restored.harness.initializeState(saved);
            restored.harness.open();
            assertEquals(rawState(reference.backend()), rawState(restored.backend()));
          }
        }
      }
    }
  }

  @ParameterizedTest
  @CsvSource({
    "false,negative",
    "true,negative",
    "false,missing",
    "true,missing",
    "false,orphan",
    "true,orphan"
  })
  @SuppressWarnings("unchecked")
  void invalidExtremaViewsRetainTheStockSourceAndEmptyNativeTarget(boolean rocks, String reason)
      throws Exception {
    Files.writeString(files.resolve("rows.json"), "{\"k\":1,\"v\":1,\"s\":\"unused\"}\n");
    try (var stock = new Fixture(rocks);
        var target = stock.nativeHarness()) {
      stock.harness.open();
      target.open();
      stock.step(row(1, "member", RowKind.INSERT));
      var backend = stock.backend();
      var view = ((List<?>) field(stock.contract, "extrema")).get(0);
      var map =
          backend.getPartitionedState(
              org.apache.flink.runtime.state.VoidNamespace.INSTANCE,
              org.apache.flink.runtime.state.VoidNamespaceSerializer.INSTANCE,
              new org.apache.flink.api.common.state.MapStateDescriptor<StringData, Long>(
                  (String) field(view, "name"),
                  (org.apache.flink.api.common.typeutils.TypeSerializer<StringData>)
                      field(view, "values"),
                  (org.apache.flink.api.common.typeutils.TypeSerializer<Long>)
                      field(view, "counts")));
      if (reason.equals("negative")) map.put(StringData.fromString("member"), -1L);
      else if (reason.equals("missing")) map.clear();
      else
        backend
            .getPartitionedState(
                org.apache.flink.runtime.state.VoidNamespace.INSTANCE,
                org.apache.flink.runtime.state.VoidNamespaceSerializer.INSTANCE,
                new org.apache.flink.api.common.state.ValueStateDescriptor<>(
                    "accState",
                    new RowDataSerializer((RowType) field(stock.contract, "accumulatorType"))))
            .clear();
      var before = rawState(backend);
      var owner = (TypedGroupStockFixture.Direct) target.getOperator();
      assertThrows(
          Exception.class,
          () -> stock.contract.importState(backend, owner.address(), owner.persistent()));
      assertEquals(before, rawState(backend));
      tech.streamfusion.Native.exportGroupTypedCanonical(
          owner.address(),
          owner.persistent(),
          -1,
          (a, s) -> {
            throw new AssertionError("validation populated the native owner");
          });
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rankExtremaCompanionsRescaleFromStockAndReturnToStock(boolean rocks) throws Exception {
    Files.writeString(files.resolve("rows.json"), "{\"k\":1,\"v\":1,\"s\":\"unused\"}\n");
    try (var reference = new Fixture(rocks)) {
      reference.harness.open();
      for (int key = 0; key < 16; key++) {
        reference.step(row(key, "base", RowKind.INSERT));
        reference.step(row(key, "z", RowKind.INSERT));
      }
      var saved = snapshot(reference.harness);
      var merged = new TreeMap<String, String>();
      for (int subtask = 0; subtask < 2; subtask++) {
        try (var fixture = new Fixture(rocks, 2, subtask);
            var target = fixture.nativeHarness()) {
          target.initializeState(
              org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness
                  .repartitionOperatorState(saved, 128, 1, 2, subtask));
          target.open();
          ((TypedGroupStockFixture.Direct) target.getOperator()).assertStorage(rocks);
          for (int key = 0; key < 16; key++) {
            var before = row(key, "base", RowKind.UPDATE_BEFORE);
            int owner =
                org.apache.flink.runtime.state.KeyGroupRangeAssignment.assignKeyToParallelOperator(
                    reference.selector.getKey(before), 128, 2);
            if (owner != subtask) continue;
            for (var step : List.of(before, row(key, "", RowKind.UPDATE_AFTER)))
              assertEquals(
                  reference.step(step),
                  nativeStep(target, step, 0, fixture.outputType, fixture.inputType));
          }
          var continued = snapshot(target);
          try (var returned = new Fixture(rocks, 2, subtask)) {
            returned.harness.initializeState(continued);
            returned.harness.open();
            for (var entry : rawState(returned.backend()).entrySet())
              assertNull(merged.put(entry.getKey(), entry.getValue()), "duplicate key group");
          }
        }
      }
      assertEquals(rawState(reference.backend()), merged);
    }
  }

  private static RowData row(int key, String text, RowKind kind) {
    var row = GenericRowData.of(key, text == null ? null : StringData.fromString(text));
    row.setRowKind(kind);
    return row;
  }

  private static Map<String, String> rawState(CheckpointableKeyedStateBackend<RowData> backend)
      throws Exception {
    var resources = backend.savepoint().getSnapshotResources();
    try (AutoCloseable release = resources::release) {
      var result = new TreeMap<String, String>();
      var metadata = resources.getMetaInfoSnapshots();
      try (var iterator = resources.createKVStateIterator()) {
        while (iterator.isValid()) {
          result.put(
              metadata.get(iterator.kvStateId()).getName()
                  + ":"
                  + Base64.getEncoder().encodeToString(iterator.key()),
              Base64.getEncoder().encodeToString(iterator.value()));
          iterator.next();
        }
      }
      return result;
    }
  }

  private StreamGraph graph(boolean enabled) throws Exception {
    var config = new Configuration();
    config.setString("streamfusion.native.enabled", Boolean.toString(enabled));
    config.setString("pipeline.max-parallelism", "128");
    var table = NativePlannerTestEnvironment.create(config);
    table.getConfig().set("table.optimizer.agg-phase-strategy", "ONE_PHASE");
    table.executeSql(
        "CREATE TABLE src(k INT,v BIGINT,s STRING) WITH"
            + " ('connector'='filesystem','format'='json','path'='"
            + files.toUri()
            + "')");
    table.executeSql(
        "CREATE TABLE out_rows(k INT,mn STRING,mx STRING,n BIGINT) WITH ('connector'='blackhole')");
    var planner = (PlannerBase) ((TableEnvironmentImpl) table).getPlanner();
    String sql =
        "INSERT INTO out_rows SELECT k,MIN(s),MAX(s),COUNT(DISTINCT s) FROM (SELECT k,s FROM"
            + " (SELECT k,v,s,ROW_NUMBER() OVER(PARTITION BY k ORDER BY v DESC) rn FROM src) WHERE"
            + " rn<=2) GROUP BY k";
    return CanonicalRegularJoinPlanTest.graph(
        planner, table, CanonicalRegularJoinPlanTest.translate(planner, sql));
  }

  private final class Fixture implements AutoCloseable {
    final boolean rocks;
    final int parallelism, subtask;
    final RowDataKeySelector selector;
    final RowType inputType, outputType;
    final NativeColumnarGroupAggregateOperator template;
    final StockGroupTypedStateContract contract;
    final KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness;

    @SuppressWarnings("unchecked")
    Fixture(boolean rocks) throws Exception {
      this(rocks, 1, 0);
    }

    @SuppressWarnings("unchecked")
    Fixture(boolean rocks, int parallelism, int subtask) throws Exception {
      this.rocks = rocks;
      this.parallelism = parallelism;
      this.subtask = subtask;
      var stock = graph(false);
      var node =
          stock.getStreamNodes().stream()
              .filter(n -> n.getOperatorFactory() instanceof SimpleOperatorFactory)
              .filter(
                  n -> {
                    var op = ((SimpleOperatorFactory<?>) n.getOperatorFactory()).getOperator();
                    return op instanceof KeyedProcessOperator
                        && ((KeyedProcessOperator<?, ?, ?>) op).getUserFunction()
                            instanceof GroupAggFunction;
                  })
              .findFirst()
              .orElseThrow();
      var operator =
          (OneInputStreamOperator<RowData, RowData>)
              ((SimpleOperatorFactory<?>) node.getOperatorFactory()).getOperator();
      selector = (RowDataKeySelector) node.getStatePartitioners()[0];
      inputType = RowType.of((LogicalType[]) field(node.getTypeSerializersIn()[0], "types"));
      outputType = RowType.of((LogicalType[]) field(node.getTypeSerializerOut(), "types"));
      assertEquals(2, inputType.getFieldCount());
      assertEquals(LogicalTypeRoot.INTEGER, inputType.getTypeAt(0).getTypeRoot());
      harness =
          new KeyedOneInputStreamOperatorTestHarness<>(
              operator, selector, selector.getProducedType(), 128, parallelism, subtask);
      harness.setStateBackend(
          rocks
              ? tech.streamfusion.compat.CanonicalTestCompat.rocksBackend()
              : new HashMapStateBackend());
      harness.setup(new RowDataSerializer(outputType));
      var nativeGraph = graph(true);
      template =
          nativeGraph.getStreamNodes().stream()
              .filter(n -> n.getOperatorFactory() instanceof SimpleOperatorFactory)
              .map(n -> ((SimpleOperatorFactory<?>) n.getOperatorFactory()).getOperator())
              .filter(NativeColumnarGroupAggregateOperator.class::isInstance)
              .map(NativeColumnarGroupAggregateOperator.class::cast)
              .findFirst()
              .orElseThrow(() -> new AssertionError(nativeGraph.getStreamingPlanAsJSON()));
      contract =
          assertInstanceOf(
              StockGroupTypedStateContract.class, field(template, "stockStateContract"));
      assertEquals(2, ((List<?>) field(contract, "extrema")).size());
    }

    @SuppressWarnings("unchecked")
    CheckpointableKeyedStateBackend<RowData> backend() {
      return (CheckpointableKeyedStateBackend<RowData>)
          harness.getOperator().<RowData>getKeyedStateBackend();
    }

    List<String> step(RowData input) throws Exception {
      harness.getOutput().clear();
      // Rank's stock exchange serializes the row and clears source-side Java STRING caches.
      harness.processElement(
          new StreamRecord<>(new RowDataSerializer(inputType).toBinaryRow(input).copy()));
      return bytes(harness.extractOutputValues(), outputType);
    }

    KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> nativeHarness()
        throws Exception {
      var operator = new TypedGroupStockFixture.Direct(template, inputType);
      operator.setStockStateContract(contract);
      int fixtureKey =
          java.util.stream.IntStream.range(0, 1280)
              .filter(
                  key ->
                      org.apache.flink.runtime.state.KeyGroupRangeAssignment
                              .assignKeyToParallelOperator(key, 128, parallelism)
                          == subtask)
              .findFirst()
              .orElseThrow();
      var target =
          new KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>(
              operator, batch -> fixtureKey, Types.INT, 128, parallelism, subtask);
      var config = new Configuration();
      if (rocks)
        config.setString(
            "state.backend.type", "tech.streamfusion.state.RocksDBNativeStateBackendFactory");
      CanonicalStateBackend.install(
          StreamExecutionEnvironment.getExecutionEnvironment(),
          config,
          target.getStreamConfig().getOperatorID().toHexString(),
          operator.getClass().getSimpleName(),
          contract,
          getClass().getClassLoader());
      target.setStateBackend(
          new CanonicalStateBackendFactory().createFromConfig(config, getClass().getClassLoader()));
      target.setup(new ArrowBatchSerializer());
      return target;
    }

    @Override
    public void close() throws Exception {
      harness.close();
    }
  }
}
