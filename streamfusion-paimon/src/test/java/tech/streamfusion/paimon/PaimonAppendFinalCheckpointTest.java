package tech.streamfusion.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PaimonAppendFinalCheckpointTest {
  private static final String COMMIT_USER = "append-job";
  private static final long FINAL_WATERMARK = 42L;

  @TempDir Path directory;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void olderCompletionCannotPublishTheFinalSnapshot(boolean finalSnapshotTaken) throws Exception {
    var table = table();
    try (var operator = harness(table);
        var firstWriter = table.newWrite(COMMIT_USER);
        var lastWriter = table.newWrite(COMMIT_USER)) {
      operator.open();
      write(operator, firstWriter, 1, Long.MAX_VALUE);
      operator.snapshot(1, 0);
      write(operator, lastWriter, 2, Long.MAX_VALUE);
      ((BoundedOneInput) operator.getOperator()).endInput();
      if (finalSnapshotTaken) {
        operator.snapshot(2, 0);
      }
      operator.notifyOfCompletedCheckpoint(1);
      assertEquals(1L, table.snapshotManager().latestSnapshot().commitIdentifier());
      assertEquals(List.of(1L), read(table));
      if (!finalSnapshotTaken) {
        operator.snapshot(2, 0);
      }
      operator.notifyOfCompletedCheckpoint(2);
      assertEquals(Long.MAX_VALUE, table.snapshotManager().latestSnapshot().commitIdentifier());
      assertEquals(FINAL_WATERMARK, table.snapshotManager().latestSnapshot().watermark());
      assertEquals(List.of(1L, 2L), read(table));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void recoveryOfEarlyFilesLeavesTheFinalCommitAvailable(boolean notifiedBeforeRecovery)
      throws Exception {
    var table = table();
    OperatorSubtaskState checkpoint;
    try (var operator = harness(table);
        var firstWriter = table.newWrite(COMMIT_USER);
        var lastWriter = table.newWrite(COMMIT_USER)) {
      operator.open();
      write(operator, firstWriter, 1, Long.MAX_VALUE);
      write(operator, lastWriter, 2, 1);
      checkpoint = operator.snapshot(1, 0);
      if (notifiedBeforeRecovery) {
        operator.notifyOfCompletedCheckpoint(1);
        assertEquals(List.of(1L, 2L), read(table));
      }
    }
    try (var restored = harness(table)) {
      restored.initializeState(checkpoint);
      restored.open();
      assertEquals(1L, table.snapshotManager().latestSnapshot().commitIdentifier());
      assertEquals(List.of(1L, 2L), read(table));
      try (var lastWriter = table.newWrite(COMMIT_USER)) {
        write(restored, lastWriter, 3, Long.MAX_VALUE);
        ((BoundedOneInput) restored.getOperator()).endInput();
        restored.snapshot(2, 0);
        restored.notifyOfCompletedCheckpoint(2);
        assertEquals(List.of(1L, 2L, 3L), read(table));
      }
    }
  }

  @Test
  void restoresTheFinalFilesAndWatermarkWithoutDuplicatingEarlyFiles() throws Exception {
    var table = table();
    OperatorSubtaskState finalCheckpoint;
    try (var operator = harness(table);
        var firstWriter = table.newWrite(COMMIT_USER);
        var lastWriter = table.newWrite(COMMIT_USER)) {
      operator.open();
      write(operator, firstWriter, 1, Long.MAX_VALUE);
      operator.snapshot(1, 0);
      write(operator, lastWriter, 2, Long.MAX_VALUE);
      ((BoundedOneInput) operator.getOperator()).endInput();
      finalCheckpoint = operator.snapshot(2, 0);
      operator.notifyOfCompletedCheckpoint(1);
      assertEquals(List.of(1L), read(table));
    }
    try (var restored = harness(table)) {
      restored.initializeState(finalCheckpoint);
      restored.open();
      assertEquals(List.of(1L, 2L), read(table));
      assertEquals(FINAL_WATERMARK, table.snapshotManager().latestSnapshot().watermark());
    }
  }

  private FileStoreTable table() throws Exception {
    var path = new org.apache.paimon.fs.Path(directory.toUri());
    var io = LocalFileIO.create();
    PaimonTestCompat.schemaManager(io, path)
        .createTable(
            Schema.newBuilder()
                .column("id", DataTypes.BIGINT())
                .options(Map.of("bucket", "-1", "write-only", "true"))
                .build());
    return FileStoreTableFactory.create(io, path);
  }

  private static OneInputStreamOperatorTestHarness<Committable, Committable> harness(
      FileStoreTable table) throws Exception {
    var factory =
        new NativePaimonAppendSink(table, 1)
            .createCommitterOperatorFactory(true, COMMIT_USER, FINAL_WATERMARK);
    return new OneInputStreamOperatorTestHarness<>(factory, 1, 1, 0);
  }

  private static void write(
      OneInputStreamOperatorTestHarness<Committable, Committable> operator,
      StreamTableWrite writer,
      long row,
      long checkpointId)
      throws Exception {
    writer.write(GenericRow.of(row));
    for (var file : writer.prepareCommit(checkpointId == Long.MAX_VALUE, checkpointId)) {
      operator.processElement(new Committable(checkpointId, file), 0);
    }
  }

  private static List<Long> read(FileStoreTable table) throws Exception {
    var builder = table.newReadBuilder();
    List<Long> rows = new ArrayList<>();
    try (var records = builder.newRead().createReader(builder.newScan().plan())) {
      records.forEachRemaining(row -> rows.add(row.getLong(0)));
    }
    rows.sort(Long::compareTo);
    return rows;
  }
}
