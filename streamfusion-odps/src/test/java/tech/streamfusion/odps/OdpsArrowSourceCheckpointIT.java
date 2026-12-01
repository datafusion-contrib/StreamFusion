package tech.streamfusion.odps;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import flink.connector.odps.com.aliyun.odps.table.configuration.CompressionCodec;
import flink.connector.odps.com.aliyun.odps.table.read.TableReadSessionBuilder;
import flink.connector.odps.com.aliyun.odps.type.TypeInfoFactory;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.CDataDictionaryProvider;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkAlignmentParams;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.groups.SourceReaderMetricGroup;
import org.apache.flink.odps.schema.OdpsColumn;
import org.apache.flink.odps.sink.table.TableUtils;
import org.apache.flink.odps.source.BatchOdpsSource;
import org.apache.flink.odps.source.OdpsSplitStrategy;
import org.apache.flink.odps.source.partition.PartitionEvent;
import org.apache.flink.odps.source.split.OdpsSourceSplit;
import org.apache.flink.odps.table.OdpsOptions;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;
import org.apache.flink.runtime.source.event.AddSplitEvent;
import org.apache.flink.runtime.source.event.NoMoreSplitsEvent;
import org.apache.flink.runtime.source.event.WatermarkAlignmentEvent;
import org.apache.flink.runtime.util.TestingTaskManagerRuntimeInfo;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.SourceOperator;
import org.apache.flink.streaming.api.operators.SourceOperatorFactory;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.apache.flink.streaming.runtime.io.DataInputStatus;
import org.apache.flink.streaming.runtime.io.PushingAsyncDataInput;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.SimpleUserCodeClassLoader;
import org.apache.flink.util.UserCodeClassLoader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.TimestampAccessor;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.NativeSourceRecord;
import tech.streamfusion.operator.WatermarkExpression;

@Timeout(90)
class OdpsArrowSourceCheckpointIT {
  private static final long WATERMARK_DELAY_MILLIS = 2;
  private static final long SPLIT_BYTES = 256L * 1024 * 1024;

  @Test
  void alignmentHoldsAndResumesBufferedArrowSlices() throws Exception {
    String endpoint = OdpsSqlIT.endpoint();
    var odps = OdpsSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      OdpsSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT)");
      OdpsSqlIT.sql(odps, "INSERT INTO " + table + " VALUES (100),(20),(30),(40)");
      var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
      var identifier = TableIdentifier.of("test_project", "default", table);
      var strategy = OdpsSplitStrategy.BYTE_SIZE;
      var split = split(connection, identifier, strategy);
      var alignment = new WatermarkAlignmentParams(2, "odps-alignment-test", 40);
      var source = source(connection, identifier, strategy, 4, null, true, alignment);
      var environment = StreamExecutionEnvironment.getExecutionEnvironment();
      var transform = (SourceTransformation<ArrowBatch, ?, ?>) source.addTo(environment, "test");
      var watermark = transform.getWatermarkStrategy();
      var parameters = watermark.getAlignmentParameters();
      assertEquals("odps-alignment-test", parameters.getWatermarkGroup());
      assertEquals(2, parameters.getMaxAllowedWatermarkDrift());
      assertEquals(40, parameters.getUpdateInterval());
      var taskConfig = new Configuration()
          .set(TaskManagerOptions.TASK_OFF_HEAP_MEMORY, MemorySize.ofMebiBytes(128));
      try (var task = MockEnvironment.builder()
              .setTaskManagerRuntimeInfo(new TestingTaskManagerRuntimeInfo(taskConfig))
              .build();
          var harness = new AbstractStreamOperatorTestHarness<ArrowBatch>(
              new SourceOperatorFactory<>(source, watermark), task)) {
        harness.open();
        var operator = (SourceOperator<ArrowBatch, ?>) harness.getOperator();
        operator.handleOperatorEvent(new AddSplitEvent<>(List.of(split), source.getSplitSerializer()));
        operator.handleOperatorEvent(new NoMoreSplitsEvent());
        operator.handleOperatorEvent(new WatermarkAlignmentEvent(97));
        var output = new BatchOutput(split.getBucketId());
        while (output.rows.isEmpty()) {
          operator.getAvailableFuture().get(10, TimeUnit.SECONDS);
          operator.emitNext(output);
        }
        assertEquals(List.of(100L), output.rows);
        assertEquals(List.of(98L), output.watermarks);
        var reader = operator.getSourceReader();
        reader.isAvailable().get(10, TimeUnit.SECONDS);
        assertFalse(operator.getAvailableFuture().isDone());
        assertEquals(DataInputStatus.NOTHING_AVAILABLE, operator.emitNext(output));
        assertEquals(List.of(100L), output.rows);
        var pending = reader.snapshotState(1);
        assertEquals(1, pending.size());
        assertEquals(1, ((OdpsSourceSplit) pending.get(0)).getRecordsToSkip());
        operator.handleOperatorEvent(new WatermarkAlignmentEvent(98));
        while (output.rows.size() < 4) {
          operator.getAvailableFuture().get(10, TimeUnit.SECONDS);
          operator.emitNext(output);
        }
        assertEquals(List.of(100L, 20L, 30L, 40L), output.rows);
        assertEquals(List.of(1, 3), output.batchSizes);
      }
    } finally {
      OdpsSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  @Test
  void pausedSplitFetchWaitsForWakeUpAndKeepsTheBufferedArrowSlice() throws Exception {
    String endpoint = OdpsSqlIT.endpoint();
    var odps = OdpsSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      OdpsSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT)");
      OdpsSqlIT.sql(odps, "INSERT INTO " + table + " VALUES (100),(20),(30),(40)");
      var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
      var identifier = TableIdentifier.of("test_project", "default", table);
      var strategy = OdpsSplitStrategy.BYTE_SIZE;
      var split = split(connection, identifier, strategy);
      var source = source(connection, identifier, strategy, 4, null, true, null);
      var output = new BatchOutput(split.getBucketId());
      var offset = new AtomicLong();
      try (var unclaimed = new OdpsArrowSource.UnclaimedBatches();
          var reader = source.new BatchSplitReader(unclaimed)) {
        reader.handleSplitsChanges(new SplitsAddition<>(List.of(split)));
        var first = reader.fetch();
        assertEquals(split.splitId(), first.nextSplit());
        first.nextRecordFromSplit().emit(output, offset::set);
        assertEquals(List.of(100L), output.rows);
        assertEquals(1, offset.get());

        var executor = Executors.newSingleThreadExecutor();
        try {
          reader.wakeUp();
          reader.pauseOrResumeSplits(List.of(split), List.of());
          var entered = new CountDownLatch(1);
          var waiting = executor.submit(() -> {
            entered.countDown();
            return reader.fetch();
          });
          assertTrue(entered.await(5, TimeUnit.SECONDS));
          assertThrows(TimeoutException.class, () -> waiting.get(250, TimeUnit.MILLISECONDS));
          reader.wakeUp();
          assertNull(waiting.get(5, TimeUnit.SECONDS).nextSplit());

          reader.wakeUp();
          assertNull(executor.submit(reader::fetch).get(5, TimeUnit.SECONDS).nextSplit());
          assertEquals(1, offset.get());
        } finally {
          reader.wakeUp();
          executor.shutdownNow();
          assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }

        reader.pauseOrResumeSplits(List.of(), List.of(split));
        var resumed = reader.fetch();
        assertEquals(split.splitId(), resumed.nextSplit());
        resumed.nextRecordFromSplit().emit(output, offset::set);
        assertEquals(List.of(100L, 20L, 30L, 40L), output.rows);
        assertEquals(List.of(1, 3), output.batchSizes);
        assertEquals(4, offset.get());
        assertEquals(Set.of(split.splitId()), reader.fetch().finishedSplits());
      }
    } finally {
      OdpsSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "ROW_OFFSET,,false", "BYTE_SIZE,,false", "ROW_OFFSET,3,false", "BYTE_SIZE,3,false",
    "ROW_OFFSET,3,true", "BYTE_SIZE,3,true"
  })
  void resumesFromTheSerializedSplitOffsetAcrossSdkBatchSizes(
      OdpsSplitStrategy strategy, Long splitRowLimit, boolean onEvent) throws Exception {
    String endpoint = OdpsSqlIT.endpoint();
    var odps = OdpsSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      OdpsSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT)");
      OdpsSqlIT.sql(odps, "INSERT INTO " + table + " VALUES (100),(20),(30),(40)");
      var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
      var identifier = TableIdentifier.of("test_project", "default", table);
      var split = split(connection, identifier, strategy);

      var original =
          source(connection, identifier, strategy, onEvent ? 4 : 1, splitRowLimit, onEvent, null);
      var first = new BatchOutput(split.getBucketId());
      OdpsSourceSplit checkpoint;
      try (var reader = start(original, split)) {
        while (first.rows.isEmpty()) poll(reader, first);
        assertEquals(List.of(100L), first.rows);
        var pending = reader.snapshotState(1);
        assertEquals(1, pending.size());
        assertEquals(1L, pending.get(0).getRecordsToSkip());
        var serializer = original.getSplitSerializer();
        checkpoint =
            serializer.deserialize(serializer.getVersion(), serializer.serialize(pending.get(0)));
      }

      int restoredBatchRows = splitRowLimit == null ? 3 : 4;
      var restored =
          source(connection, identifier, strategy, restoredBatchRows, splitRowLimit, onEvent, null);
      var remaining = new BatchOutput(checkpoint.getBucketId());
      try (var reader = start(restored, checkpoint)) {
        while (poll(reader, remaining) != InputStatus.END_OF_INPUT) {
          // The checkpoint falls in the middle of the first SDK batch in this reader.
        }
      }
      assertEquals(
          splitRowLimit == null ? List.of(20L, 30L, 40L) : List.of(20L, 30L),
          remaining.rows);
      if (splitRowLimit != null) {
        var completed = new OdpsSourceSplit(
            split.splitId(), split.getSplitIndex(), split.getSplit(), split.getBatchReadSession(),
            splitRowLimit);
        try (var reader = start(restored, completed)) {
          var afterLimit = new BatchOutput(completed.getBucketId());
          while (poll(reader, afterLimit) != InputStatus.END_OF_INPUT) {
            // A split restored at the cap must finish without emitting more data.
          }
          assertEquals(List.of(), afterLimit.rows);
        }
      }
    } finally {
      OdpsSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void closingSourceReleasesPrefetchedSpilledArrowBatches(boolean deliverFirst) throws Exception {
    String endpoint = OdpsSqlIT.endpoint();
    var odps = OdpsSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    var directory = Path.of(System.getProperty("java.io.tmpdir"), "odps-sdk-disk-spill-v1");
    var existing = spillWorkspaces(directory);
    var delivered = new AtomicReference<ArrowBatch>();
    try {
      OdpsSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT)");
      OdpsSqlIT.sql(odps, "INSERT INTO " + table + " VALUES (100),(20),(30),(40)");
      var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
      var identifier = TableIdentifier.of("test_project", "default", table);
      var strategy = OdpsSplitStrategy.BYTE_SIZE;
      var split = split(connection, identifier, strategy);
      var source = source(connection, identifier, strategy, spillingSourceOptions(1), null, false, null);

      try (var reader = source.createReader(new ReaderContext())) {
        reader.start();
        reader.addSplits(List.of(split));
        reader.isAvailable().get(10, TimeUnit.SECONDS);
        assertEquals(existing.size() + 1, spillWorkspaces(directory).size());
        if (deliverFirst) {
          var output = new BatchOutput(split.getBucketId()) {
            @Override
            public void collect(ArrowBatch batch, long timestamp) {
              delivered.set(batch);
            }
          };
          reader.pollNext(output);
          assertNotNull(delivered.get());
        }
      }
      if (deliverFirst) {
        try (var root = delivered.get().root()) {
          assertEquals(100L, ((BigIntVector) root.getVector(0)).get(0));
          assertEquals(existing.size() + 1, spillWorkspaces(directory).size());
        }
      }
      assertEquals(existing, spillWorkspaces(directory));
    } finally {
      if (delivered.get() != null) {
        new NativeSourceRecord(delivered.get(), 0, Long.MIN_VALUE).discardUnclaimed();
      }
      OdpsSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  @Test
  void partitionSwitchWakesIdleReaderAndDiscardsPrefetchedArrow() throws Exception {
    String endpoint = OdpsSqlIT.endpoint();
    var odps = OdpsSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    var directory = Path.of(System.getProperty("java.io.tmpdir"), "odps-sdk-disk-spill-v1");
    var existing = spillWorkspaces(directory);
    try {
      OdpsSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT)");
      OdpsSqlIT.sql(odps, "INSERT INTO " + table + " VALUES (100),(20),(30),(40)");
      var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
      var identifier = TableIdentifier.of("test_project", "default", table);
      var strategy = OdpsSplitStrategy.BYTE_SIZE;
      var split = split(connection, identifier, strategy);
      var old = new OdpsSourceSplit(PartitionEvent.prefix(2) + "test", split.getSplitIndex(),
          split.getSplit(), split.getBatchReadSession());
      var next = new OdpsSourceSplit(PartitionEvent.prefix(3) + "test", split.getSplitIndex(),
          split.getSplit(), split.getBatchReadSession(), 1);
      var options = spillingSourceOptions(1).set(OdpsOptions.SCAN_PARTITION_LATEST, true);
      var source = source(connection, identifier, strategy, options, null, false, null);
      var context = new ReaderContext();
      try (var reader = source.createReader(context)) {
        reader.start();
        var registering = reader.isAvailable();
        assertFalse(registering.isDone());
        reader.handleSourceEvents(PartitionEvent.switchTo(1));
        assertTrue(registering.isDone());
        var waiting = reader.isAvailable();
        assertFalse(waiting.isDone());
        reader.handleSourceEvents(PartitionEvent.switchTo(2));
        assertTrue(waiting.isDone(), "A switch must wake Flink even if the old split reader is idle");

        reader.addSplits(List.of(old));
        reader.isAvailable().get(10, TimeUnit.SECONDS);
        assertEquals(existing.size() + 1, spillWorkspaces(directory).size());
        reader.handleSourceEvents(PartitionEvent.switchTo(3));
        assertEquals(existing, spillWorkspaces(directory));
        assertEquals(List.of(1L, 2L, 3L), context.readyEpochs);

        reader.addSplits(List.of(old, next));
        var output = new BatchOutput(next.getBucketId());
        while (output.rows.isEmpty()) poll(reader, output);
        assertEquals(List.of(20L), output.rows);
        var snapshot = reader.snapshotState(171);
        assertTrue(snapshot.stream().anyMatch(saved -> saved.splitId().equals(next.splitId())
            && saved.getRecordsToSkip() == 2));
        assertTrue(snapshot.stream().anyMatch(saved ->
            PartitionEvent.isMarker(saved) && PartitionEvent.markerEpoch(saved) == 3));
      }
      assertEquals(existing, spillWorkspaces(directory));
    } finally {
      OdpsSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  private static Configuration spillingSourceOptions(int batchRows) {
    return new Configuration()
        .set(OdpsOptions.SPLIT_BATCH_READ_SIZE, batchRows)
        .set(OdpsOptions.SCAN_DISK_SPILL_ENABLED, true)
        .set(OdpsOptions.SCAN_DISK_SPILL_MEMORY_CAPACITY, 0);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void projectedDiskSpillKeepsRetainedBatchesReadableAndCleansUp(boolean limit) throws Exception {
    String endpoint = OdpsSqlIT.endpoint();
    var odps = OdpsSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    var namespace = Path.of(System.getProperty("java.io.tmpdir"), "odps-sdk-disk-spill-v1");
    var before = spillWorkspaces(namespace);
    try {
      OdpsSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT,unused STRING)");
      int count = 64;
      String values = LongStream.range(0, count)
          .mapToObj(id -> "(" + id + ",'ignored')")
          .collect(Collectors.joining(","));
      OdpsSqlIT.sql(odps, "INSERT INTO " + table + " VALUES " + values);
      var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
      var identifier = TableIdentifier.of("test_project", "default", table);
      var strategy = OdpsSplitStrategy.BYTE_SIZE;
      var split = split(connection, identifier, strategy);
      var options = spillingSourceOptions(4);
      var source = source(connection, identifier, strategy, options, limit ? 7L : null, false, null);
      var output = new BatchOutput(split.getBucketId());
      var offset = new AtomicLong();
      try (var unclaimed = new OdpsArrowSource.UnclaimedBatches();
          var reader = source.new BatchSplitReader(unclaimed)) {
        reader.handleSplitsChanges(new SplitsAddition<>(List.of(split)));
        var records = reader.fetch();
        assertEquals(split.splitId(), records.nextSplit());
        var first = records.nextRecordFromSplit();
        long valuesAddress;
        VectorSchemaRoot retained;
        try (var batch = first.batch().root()) {
          assertEquals(4, first.nextOffset());
          assertEquals(
              List.of("id", "bid", "btime"),
              batch.getSchema().getFields().stream()
                  .map(field -> field.getName())
                  .collect(Collectors.toList()));
          valuesAddress = batch.getVector(0).getDataBuffer().memoryAddress();
          retained = passThroughRust(batch);
        }
        try (retained) {
          var active = spillWorkspaces(namespace);
          active.removeAll(before);
          assertEquals(1, active.size());
          var workspace = active.iterator().next();
          try (var files = Files.list(workspace)) {
            assertTrue(files.anyMatch(file -> file.getFileName().toString().endsWith(".arrow")));
          }
          while (true) {
            var next = reader.fetch();
            if (next.finishedSplits().contains(split.splitId())) break;
            assertEquals(split.splitId(), next.nextSplit());
            next.nextRecordFromSplit().emit(output, offset::set);
          }
          int expected = limit ? 7 : count;
          assertEquals(
              LongStream.range(4, expected).boxed().collect(Collectors.toList()), output.rows);
          assertEquals(expected, offset.get());
          var ids = (BigIntVector) retained.getVector(0);
          assertEquals(valuesAddress, ids.getDataBuffer().memoryAddress());
          assertEquals(4, retained.getRowCount());
          for (int row = 0; row < retained.getRowCount(); row++) {
            assertEquals(row, ids.get(row));
          }
        }
      }
      assertEquals(before, spillWorkspaces(namespace));
    } finally {
      OdpsSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  private static VectorSchemaRoot passThroughRust(VectorSchemaRoot batch) {
    var allocator = NativeAllocator.SHARED;
    try (var dictionaries = new CDataDictionaryProvider();
        var input = ArrowArray.allocateNew(allocator);
        var inputSchema = ArrowSchema.allocateNew(allocator);
        var output = ArrowArray.allocateNew(allocator);
        var outputSchema = ArrowSchema.allocateNew(allocator)) {
      try {
        Data.exportVectorSchemaRoot(allocator, batch, dictionaries, input, inputSchema);
        Native.echoBatch(
            input.memoryAddress(), inputSchema.memoryAddress(),
            output.memoryAddress(), outputSchema.memoryAddress());
      } finally {
        if (input.snapshot().release != 0) input.release();
        if (inputSchema.snapshot().release != 0) inputSchema.release();
      }
      return Data.importVectorSchemaRoot(allocator, output, outputSchema, dictionaries);
    }
  }

  private static Set<Path> spillWorkspaces(Path namespace) throws IOException {
    if (!Files.exists(namespace)) return new HashSet<>();
    try (var directories = Files.list(namespace)) {
      return directories.filter(Files::isDirectory).collect(Collectors.toSet());
    }
  }

  private static OdpsSourceSplit split(
      OdpsConf connection, TableIdentifier table, OdpsSplitStrategy strategy) throws Exception {
    var session =
        new TableReadSessionBuilder()
            .identifier(table)
            .requiredDataColumns(List.of("id"))
            .withSettings(TableUtils.getEnvironmentSettings(connection))
            .withSplitOptions(strategy.init(SPLIT_BYTES).withCrossPartition(false).build())
            .buildBatchReadSession();
    var splits = strategy.getSplits(session.getInputSplitAssigner());
    assertEquals(1, splits.length);
    return new OdpsSourceSplit("test-split", 0, splits[0], session);
  }

  private static OdpsArrowSource<?> source(
      OdpsConf connection,
      TableIdentifier table,
      OdpsSplitStrategy strategy,
      int batchRows,
      Long splitRowLimit,
      boolean onEvent,
      WatermarkAlignmentParams alignment) {
    return source(
        connection, table, strategy,
        new Configuration().set(OdpsOptions.SPLIT_BATCH_READ_SIZE, batchRows),
        splitRowLimit, onEvent, alignment);
  }

  private static OdpsArrowSource<?> source(
      OdpsConf connection,
      TableIdentifier table,
      OdpsSplitStrategy strategy,
      Configuration options,
      Long splitRowLimit,
      boolean onEvent,
      WatermarkAlignmentParams alignment) {
    int batchRows = options.get(OdpsOptions.SPLIT_BATCH_READ_SIZE);
    var type = RowType.of(new LogicalType[] {new BigIntType()}, new String[] {"id"});
    var delegate =
        new BatchOdpsSource(
            connection,
            false,
            table,
            List.of(),
            new OdpsColumn[] {new OdpsColumn("id", TypeInfoFactory.BIGINT)},
            new OdpsColumn[0],
            InternalTypeInfo.of(type),
            batchRows,
            false,
            strategy,
            CompressionCodec.NO_COMPRESSION,
            SPLIT_BYTES,
            null,
            ZoneId.of("UTC"));
    var withMetadata =
        RowType.of(
            new LogicalType[] {new BigIntType(), new IntType(), new LocalZonedTimestampType(3)},
            new String[] {"id", "bid", "btime"});
    return new OdpsArrowSource<>(
        delegate,
        connection,
        options,
        withMetadata,
        List.of("bucket_id", "bucket_time"),
        Set.of(),
        0,
        WatermarkExpression.subtractMillis(0, WATERMARK_DELAY_MILLIS),
        0,
        splitRowLimit,
        onEvent,
        alignment);
  }

  private static SourceReader<ArrowBatch, OdpsSourceSplit> start(
      OdpsArrowSource<?> source, OdpsSourceSplit split) {
    var reader = source.createReader(new ReaderContext());
    reader.addSplits(List.of(split));
    reader.notifyNoMoreSplits();
    reader.start();
    return reader;
  }

  private static InputStatus poll(SourceReader<ArrowBatch, OdpsSourceSplit> reader, BatchOutput out)
      throws Exception {
    reader.isAvailable().get(10, TimeUnit.SECONDS);
    return reader.pollNext(out);
  }

  private static final class ReaderContext implements SourceReaderContext {
    private final List<Long> readyEpochs = new ArrayList<>();
    private final Configuration options =
        new Configuration()
            .set(TaskManagerOptions.TASK_OFF_HEAP_MEMORY, MemorySize.ofMebiBytes(128));
    private final SourceReaderMetricGroup metrics =
        InternalSourceReaderMetricGroup.wrap(
            UnregisteredMetricGroups.createUnregisteredOperatorMetricGroup());

    @Override
    public SourceReaderMetricGroup metricGroup() {
      return metrics;
    }

    @Override
    public Configuration getConfiguration() {
      return options;
    }

    @Override
    public String getLocalHostName() {
      return "localhost";
    }

    @Override
    public int getIndexOfSubtask() {
      return 0;
    }

    @Override
    public void sendSplitRequest() {}

    @Override
    public void sendSourceEventToCoordinator(SourceEvent event) {
      if (event instanceof PartitionEvent && ((PartitionEvent) event).kind == PartitionEvent.Kind.READY) {
        readyEpochs.add(((PartitionEvent) event).epoch);
      }
    }

    @Override
    public UserCodeClassLoader getUserCodeClassLoader() {
      return SimpleUserCodeClassLoader.create(getClass().getClassLoader());
    }
  }

  private static class BatchOutput
      implements ReaderOutput<ArrowBatch>, PushingAsyncDataInput.DataOutput<ArrowBatch> {
    private final List<Long> rows = new ArrayList<>();
    private final List<Long> watermarks = new ArrayList<>();
    private final List<Integer> batchSizes = new ArrayList<>();
    private final int bucket;

    BatchOutput(int bucket) {
      this.bucket = bucket;
    }

    @Override
    public void collect(ArrowBatch batch) {
      throw new AssertionError("Expected an event-time timestamp on every batch");
    }

    @Override
    public void collect(ArrowBatch batch, long timestamp) {
      try (var root = batch.root()) {
        batchSizes.add(root.getRowCount());
        var id = (BigIntVector) root.getVector(0);
        var bucketId = (IntVector) root.getVector(1);
        var bucketTime = new TimestampAccessor(root.getVector(2));
        assertEquals(root.getRowCount(), bucketId.getValueCount());
        assertEquals(root.getRowCount(), root.getVector(2).getValueCount());
        long maxRowTime = Long.MIN_VALUE;
        for (int index = 0; index < root.getRowCount(); index++) {
          long epochMillis = id.get(index);
          rows.add(epochMillis);
          maxRowTime = Math.max(maxRowTime, epochMillis);
          assertEquals(bucket, bucketId.get(index));
          assertEquals(bucket, bucketTime.getMillis(index));
          assertEquals(0, bucketTime.getNanoOfMillisecond(index));
        }
        assertEquals(maxRowTime, timestamp);
        assertEquals(maxRowTime - WATERMARK_DELAY_MILLIS, batch.sourceWatermarkMillis());
      }
    }

    @Override
    public void emitRecord(StreamRecord<ArrowBatch> record) {
      collect(record.getValue(), record.getTimestamp());
    }

    @Override
    public void emitWatermark(org.apache.flink.streaming.api.watermark.Watermark watermark) {
      watermarks.add(watermark.getTimestamp());
    }

    @Override
    public void emitWatermarkStatus(WatermarkStatus status) {}

    @Override
    public void emitLatencyMarker(LatencyMarker marker) {}

    @Override
    public void emitWatermark(Watermark watermark) {}

    @Override
    public void markIdle() {}

    @Override
    public void markActive() {}

    @Override
    public SourceOutput<ArrowBatch> createOutputForSplit(String split) {
      return this;
    }

    @Override
    public void releaseOutputForSplit(String split) {}
  }
}
