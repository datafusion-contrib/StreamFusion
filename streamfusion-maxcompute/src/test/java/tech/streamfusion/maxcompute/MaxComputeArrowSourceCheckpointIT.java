package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import flink.connector.odps.com.aliyun.odps.table.configuration.CompressionCodec;
import flink.connector.odps.com.aliyun.odps.table.configuration.IncrementalOptions;
import flink.connector.odps.com.aliyun.odps.table.read.TableReadSessionBuilder;
import flink.connector.odps.com.aliyun.odps.type.TypeInfoFactory;
import flink.connector.odps.com.google.gson.JsonParser;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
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
import org.apache.arrow.vector.TinyIntVector;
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
import org.apache.flink.odps.source.split.OdpsSourceSplitSerializer;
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
import org.apache.flink.types.RowKind;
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
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.operator.WatermarkExpression;

@Timeout(90)
class MaxComputeArrowSourceCheckpointIT {
  private static final long WATERMARK_DELAY_MILLIS = 2;
  private static final long SPLIT_BYTES = 256L * 1024 * 1024;

  @Test
  void metadataOnlyRowRangesResumeAndFinishWithoutReadingPayload() throws Exception {
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
    var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
    var table = TableIdentifier.of("test_project", "default", "snapshots");
    var dataRequests = new AtomicLong();
    server.createContext("/api/storage/v1/projects/test_project/schemas/default/tables/snapshots",
        exchange -> {
          try {
            String path = exchange.getRequestURI().getPath();
            if (exchange.getRequestMethod().equals("POST") && path.endsWith("/sessions")) {
              String response = "{\"SessionId\":\"snapshot-split\",\"SessionStatus\":\"Normal\","
                  + "\"SessionType\":\"batch_read\",\"RecordCount\":5,\"SplitMode\":\"RowOffset\"}";
              sendResponse(exchange, "application/json", response.getBytes(StandardCharsets.UTF_8));
            } else {
              if (path.endsWith("/data")) dataRequests.incrementAndGet();
              exchange.sendResponseHeaders(404, -1);
            }
          } finally {
            exchange.close();
          }
        });
    server.start();
    try {
      var strategy = OdpsSplitStrategy.ROW_OFFSET;
      var split = split(connection, table, strategy);
      var type =
          RowType.of(
              new LogicalType[] {new IntType(), new LocalZonedTimestampType(3)},
              new String[] {"bid", "btime"});
      var source =
          new MaxComputeArrowSource<>(
              snapshotDelegate(connection, table, strategy, type, 2),
              connection,
              new Configuration().set(OdpsOptions.SPLIT_BATCH_READ_SIZE, 2),
              type,
              List.of("bucket_id", "bucket_time"),
              Set.of("id"),
              -1,
              null,
              0,
              3L);
      var batches = new ArrayList<Integer>();
      var output = new BatchOutput(split.getBucketId()) {
        @Override
        public void collect(ArrowBatch batch) {
          try (var root = batch.root()) {
            batches.add(root.getRowCount());
            var ids = (IntVector) root.getVector(0);
            var times = new TimestampAccessor(root.getVector(1));
            for (int row = 0; row < root.getRowCount(); row++) {
              assertEquals(split.getBucketId(), ids.get(row));
              assertEquals(split.getBucketId(), times.getMillis(row));
            }
          }
        }
      };
      OdpsSourceSplit restored;
      try (var reader = start(source, split)) {
        while (batches.isEmpty()) poll(reader, output);
        assertEquals(List.of(2), batches);
        var checkpoint = reader.snapshotState(1L).get(0);
        assertEquals(2L, checkpoint.getRecordsToSkip());
        var serializer = source.getSplitSerializer();
        restored = serializer.deserialize(serializer.getVersion(), serializer.serialize(checkpoint));
      }
      try (var reader = start(source, restored)) {
        while (poll(reader, output) != InputStatus.END_OF_INPUT) {}
      }
      assertEquals(List.of(2, 1), batches);
      assertEquals(0L, dataRequests.get());
    } finally {
      server.stop(0);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"__meta_op_type", "__operation"})
  void incrementalOperationStaysWithProjectedPayloadAfterRestore(String operation)
      throws Exception {
    var firstResponse = incrementalArrow(operation, 2, 2, 2, 1);
    var restoredResponse = incrementalArrow(operation, 1, 6);
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
    var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
    var table = TableIdentifier.of("test_project", "default", "changes");
    var strategy = OdpsSplitStrategy.BYTE_SIZE;
    var dataRequests = new ConcurrentLinkedQueue<URI>();
    var sessionRequest = new AtomicReference<String>();
    var sessionUri = new AtomicReference<URI>();
    server.createContext("/api/storage/v1/projects/test_project/schemas/default/tables/changes",
        exchange -> {
          try {
            var uri = exchange.getRequestURI();
            if (exchange.getRequestMethod().equals("POST") && uri.getPath().endsWith("/sessions")) {
              sessionUri.set(uri);
              sessionRequest.set(new String(
                  exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
              String response = "{\"SessionId\":\"changes-split\",\"SessionStatus\":\"Normal\","
                  + "\"SessionType\":\"incremental_read\",\"SplitsCount\":1,\"SplitMode\":\"Size\","
                  + "\"IncrementalReadOptions\":{\"StartVersion\":10,\"EndVersion\":11,\"Mode\":\"cdc\"}}";
              sendResponse(exchange, "application/json", response.getBytes(StandardCharsets.UTF_8));
            } else if (exchange.getRequestMethod().equals("GET") && uri.getPath().endsWith("/data")) {
              dataRequests.add(uri);
              byte[] response =
                  uri.getQuery().contains("max_batch_rows=2") ? firstResponse : restoredResponse;
              sendResponse(exchange, "application/vnd.apache.arrow.stream", response);
            } else {
              exchange.sendResponseHeaders(404, -1);
            }
          } finally {
            exchange.close();
          }
        });
    server.start();
    try {
      var session = new TableReadSessionBuilder()
          .identifier(table)
          .requiredDataColumns(List.of("id"))
          .withSettings(TableUtils.getEnvironmentSettings(connection))
          .withSplitOptions(strategy.init(SPLIT_BYTES).withCrossPartition(false).build())
          .withIncrementalOptions(IncrementalOptions.newBuilder()
              .startVersion(10L)
              .endVersion(11L)
              .withIncrementalMode(IncrementalOptions.IncrementalMode.CDC)
              .build())
          .buildIncrementalReadSession();
      var splits = strategy.getSplits(session.getInputSplitAssigner());
      assertEquals(1, splits.length);
      assertTrue(sessionUri.get().getQuery().contains("session_type=incremental_read"));
      assertEquals("[\"id\"]", JsonParser.parseString(sessionRequest.get())
          .getAsJsonObject().getAsJsonArray("RequiredDataColumns").toString());
      var split = new OdpsSourceSplit("test-changes", 0, splits[0], session);
      var changes = new ArrayList<String>();
      var output = new BatchOutput(split.getBucketId()) {
        @Override
        public void collect(ArrowBatch batch, long timestamp) {
          try (var root = batch.root(); var throughRust = passThroughRust(root)) {
            var ids = (BigIntVector) throughRust.getVector(0);
            var kinds = (TinyIntVector) throughRust.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
            assertEquals(((BigIntVector) root.getVector(0)).getDataBufferAddress(),
                ids.getDataBufferAddress());
            assertEquals(((TinyIntVector) root.getVector(RowDataArrowConverter.ROW_KIND_COLUMN))
                .getDataBufferAddress(), kinds.getDataBufferAddress());
            for (int row = 0; row < throughRust.getRowCount(); row++) {
              changes.add(RowKind.fromByteValue(kinds.get(row)).shortString() + ids.get(row));
            }
          }
        }
      };
      OdpsSourceSplit checkpoint;
      try (var reader = start(source(connection, table, strategy, 2, 6L, false, null), split)) {
        while (changes.isEmpty()) poll(reader, output);
        assertEquals(List.of("+I100", "-U101"), changes);
        checkpoint = reader.snapshotState(1L).get(0);
        assertEquals(2L, checkpoint.getRecordsToSkip());
      }
      var serializer = new OdpsSourceSplitSerializer();
      var restored = serializer.deserialize(serializer.getVersion(), serializer.serialize(checkpoint));
      try (var reader = start(source(connection, table, strategy, 6, 6L, false, null), restored)) {
        while (poll(reader, output) != InputStatus.END_OF_INPUT) {}
      }
      assertEquals(List.of("+I100", "-U101", "+U102", "+U103", "-D104", "+I105"), changes);
      assertEquals(2, dataRequests.size());
      for (var request : dataRequests) {
        assertTrue(request.getQuery().contains("session_id=changes-split"), request.toString());
        assertTrue(request.getQuery().contains("split_index=0"), request.toString());
        assertFalse(request.getQuery().contains("row_index="), request.toString());
      }
    } finally {
      server.stop(0);
    }
  }

  private static byte[] incrementalArrow(String operation, int... sizes) throws IOException {
    byte[] operations = {2, 16, 8, 32, 4, 2, 4};
    var bytes = new ByteArrayOutputStream();
    try (var allocator = new flink.connector.odps.org.apache.arrow.memory.RootAllocator();
        var root = new flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot(List.of(
            new flink.connector.odps.org.apache.arrow.vector.BigIntVector("id", allocator),
            new flink.connector.odps.org.apache.arrow.vector.TinyIntVector(operation, allocator)));
        var writer = new flink.connector.odps.org.apache.arrow.vector.ipc.ArrowStreamWriter(
            root, null, bytes)) {
      var ids = (flink.connector.odps.org.apache.arrow.vector.BigIntVector) root.getVector(0);
      var kinds = (flink.connector.odps.org.apache.arrow.vector.TinyIntVector) root.getVector(1);
      writer.start();
      int offset = 0;
      for (int size : sizes) {
        root.allocateNew();
        for (int row = 0; row < size; row++, offset++) {
          ids.set(row, 100L + offset);
          kinds.set(row, operations[offset]);
        }
        root.setRowCount(size);
        writer.writeBatch();
      }
      writer.end();
    }
    return bytes.toByteArray();
  }

  private static void sendResponse(HttpExchange exchange, String contentType, byte[] bytes)
      throws IOException {
    exchange.getResponseHeaders().set("Content-Type", contentType);
    exchange.sendResponseHeaders(200, bytes.length);
    exchange.getResponseBody().write(bytes);
  }

  @Test
  void alignmentHoldsAndResumesBufferedArrowSlices() throws Exception {
    String endpoint = MaxComputeSqlIT.endpoint();
    var odps = MaxComputeSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      MaxComputeSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT)");
      MaxComputeSqlIT.sql(odps, "INSERT INTO " + table + " VALUES (100),(20),(30),(40)");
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
      MaxComputeSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  @Test
  void pausedSplitFetchWaitsForWakeUpAndKeepsTheBufferedArrowSlice() throws Exception {
    String endpoint = MaxComputeSqlIT.endpoint();
    var odps = MaxComputeSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      MaxComputeSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT)");
      MaxComputeSqlIT.sql(odps, "INSERT INTO " + table + " VALUES (100),(20),(30),(40)");
      var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
      var identifier = TableIdentifier.of("test_project", "default", table);
      var strategy = OdpsSplitStrategy.BYTE_SIZE;
      var split = split(connection, identifier, strategy);
      var source = source(connection, identifier, strategy, 4, null, true, null);
      var output = new BatchOutput(split.getBucketId());
      var offset = new AtomicLong();
      try (var unclaimed = new MaxComputeArrowSource.UnclaimedBatches();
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
      MaxComputeSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "ROW_OFFSET,,false", "BYTE_SIZE,,false", "ROW_OFFSET,3,false", "BYTE_SIZE,3,false",
    "ROW_OFFSET,3,true", "BYTE_SIZE,3,true"
  })
  void resumesFromTheSerializedSplitOffsetAcrossSdkBatchSizes(
      OdpsSplitStrategy strategy, Long splitRowLimit, boolean onEvent) throws Exception {
    String endpoint = MaxComputeSqlIT.endpoint();
    var odps = MaxComputeSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      MaxComputeSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT)");
      MaxComputeSqlIT.sql(odps, "INSERT INTO " + table + " VALUES (100),(20),(30),(40)");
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
      MaxComputeSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  @Test
  void restoresIndexedBucketSplitAndMetadataAcrossSdkBatchSizes() throws Exception {
    try (var storage = new MaxComputeBucketReadFixture(MaxComputeSqlIT.endpoint(), "buckets", "id")) {
      String endpoint = storage.endpoint();
      var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
      var table = TableIdentifier.of("test_project", "default", "buckets");
      var strategy = OdpsSplitStrategy.BUCKET;
      var session = new TableReadSessionBuilder()
          .identifier(table)
          .requiredDataColumns(List.of("id"))
          .withSettings(TableUtils.getEnvironmentSettings(connection))
          .withSplitOptions(strategy.init(SPLIT_BYTES).withCrossPartition(false).build())
          .buildBatchReadSession();
      var splits = strategy.getSplits(session.getInputSplitAssigner());
      assertEquals(2, splits.length);
      var split = new OdpsSourceSplit("bucket-zero", 0, splits[0], session);
      assertEquals(3, split.getBucketId());
      var output = new BatchOutput(3);
      var first = source(connection, table, strategy, 1, null, false, null);
      OdpsSourceSplit restored;
      try (var reader = start(first, split)) {
        while (output.rows.isEmpty()) poll(reader, output);
        assertEquals(List.of(10L), output.rows);
        var checkpoint = reader.snapshotState(1L).get(0);
        assertEquals(1, checkpoint.getRecordsToSkip());
        var serializer = first.getSplitSerializer();
        restored = serializer.deserialize(serializer.getVersion(), serializer.serialize(checkpoint));
      }
      assertEquals(3, restored.getBucketId());
      assertEquals(0, restored.getSplitIndex());
      try (var reader = start(source(connection, table, strategy, 2, null, false, null), restored)) {
        while (poll(reader, output) != InputStatus.END_OF_INPUT) {}
      }
      assertEquals(List.of(10L, 20L), output.rows);
      assertEquals(List.of(1, 1), output.batchSizes);
      assertEquals(2, storage.dataRequests.size());
      for (var request : storage.dataRequests) {
        assertTrue(request.getQuery().contains("split_index=0"), request::toString);
        assertFalse(request.getQuery().contains("row_index="), request::toString);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void closingSourceReleasesPrefetchedSpilledArrowBatches(boolean deliverFirst) throws Exception {
    String endpoint = MaxComputeSqlIT.endpoint();
    var odps = MaxComputeSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    var directory = Path.of(System.getProperty("java.io.tmpdir"), "odps-sdk-disk-spill-v1");
    var existing = spillWorkspaces(directory);
    var delivered = new AtomicReference<ArrowBatch>();
    try {
      MaxComputeSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT)");
      MaxComputeSqlIT.sql(odps, "INSERT INTO " + table + " VALUES (100),(20),(30),(40)");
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
      MaxComputeSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  @Test
  void partitionSwitchWakesIdleReaderAndDiscardsPrefetchedArrow() throws Exception {
    String endpoint = MaxComputeSqlIT.endpoint();
    var odps = MaxComputeSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    var directory = Path.of(System.getProperty("java.io.tmpdir"), "odps-sdk-disk-spill-v1");
    var existing = spillWorkspaces(directory);
    try {
      MaxComputeSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT)");
      MaxComputeSqlIT.sql(odps, "INSERT INTO " + table + " VALUES (100),(20),(30),(40)");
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
      MaxComputeSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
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
    String endpoint = MaxComputeSqlIT.endpoint();
    var odps = MaxComputeSqlIT.client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    var namespace = Path.of(System.getProperty("java.io.tmpdir"), "odps-sdk-disk-spill-v1");
    var before = spillWorkspaces(namespace);
    try {
      MaxComputeSqlIT.sql(odps, "CREATE TABLE " + table + "(id BIGINT,unused STRING)");
      int count = 64;
      String values = LongStream.range(0, count)
          .mapToObj(id -> "(" + id + ",'ignored')")
          .collect(Collectors.joining(","));
      MaxComputeSqlIT.sql(odps, "INSERT INTO " + table + " VALUES " + values);
      var connection = new OdpsConf("test-ak", "test-sk", endpoint, "test_project", endpoint);
      var identifier = TableIdentifier.of("test_project", "default", table);
      var strategy = OdpsSplitStrategy.BYTE_SIZE;
      var split = split(connection, identifier, strategy);
      var options = spillingSourceOptions(4);
      var source = source(connection, identifier, strategy, options, limit ? 7L : null, false, null);
      var output = new BatchOutput(split.getBucketId());
      var offset = new AtomicLong();
      try (var unclaimed = new MaxComputeArrowSource.UnclaimedBatches();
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
      MaxComputeSqlIT.sql(odps, "DROP TABLE IF EXISTS " + table);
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

  private static MaxComputeArrowSource<?> source(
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

  private static MaxComputeArrowSource<?> source(
      OdpsConf connection,
      TableIdentifier table,
      OdpsSplitStrategy strategy,
      Configuration options,
      Long splitRowLimit,
      boolean onEvent,
      WatermarkAlignmentParams alignment) {
    int batchRows = options.get(OdpsOptions.SPLIT_BATCH_READ_SIZE);
    var type = RowType.of(new LogicalType[] {new BigIntType()}, new String[] {"id"});
    var withMetadata =
        RowType.of(
            new LogicalType[] {new BigIntType(), new IntType(), new LocalZonedTimestampType(3)},
            new String[] {"id", "bid", "btime"});
    return new MaxComputeArrowSource<>(
        snapshotDelegate(connection, table, strategy, type, batchRows),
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

  private static BatchOdpsSource snapshotDelegate(
      OdpsConf connection, TableIdentifier table, OdpsSplitStrategy strategy, RowType type,
      int batchRows) {
    return new BatchOdpsSource(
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
  }

  private static SourceReader<ArrowBatch, OdpsSourceSplit> start(
      MaxComputeArrowSource<?> source, OdpsSourceSplit split) {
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
