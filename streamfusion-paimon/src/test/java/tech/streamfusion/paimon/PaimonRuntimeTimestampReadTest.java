package tech.streamfusion.paimon;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.arrow.TimestampAccessor;

class PaimonRuntimeTimestampReadTest {
  static Stream<Arguments> formatsAndPrecisions() {
    return Stream.of("parquet", "orc").flatMap(format ->
        Stream.of(0, 1, 2, 3, 4, 5, 6, 9).map(precision -> Arguments.of(format, precision)));
  }

  @ParameterizedTest
  @MethodSource("formatsAndPrecisions")
  void readPreservesRuntimeFractionsAtEverySupportedPrecision(String format, int precision)
      throws Exception {
    var type = new RowType(List.of(
        new DataField(0, "id", DataTypes.INT().notNull()),
        new DataField(1, "ts", DataTypes.TIMESTAMP(precision)),
        new DataField(2, "ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(precision))));
    var table = PaimonMergeEngineTest.table(
        Map.of("bucket", "1", "file.format", format, "write-only", "true"), type);
    var builder = table.newStreamWriteBuilder().withCommitUser("runtime-fractions");
    try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
      int nanos = precision > 3 ? 345678 : 0;
      writer.write(GenericRow.of(1, Timestamp.fromEpochMillis(1700000000212L, nanos),
          Timestamp.fromEpochMillis(1700000000789L, precision > 3 ? 654321 : 0)));
      writer.write(GenericRow.of(2, Timestamp.fromEpochMillis(-1), Timestamp.fromEpochMillis(-212)));
      writer.write(GenericRow.of(3, null, null));
      writer.write(GenericRow.of(4, Timestamp.fromEpochMillis(1700000000212L,
          precision > 3 ? 345000 : 0), Timestamp.fromEpochMillis(1700000000789L,
          precision > 3 ? 654000 : 0)));
      writer.write(GenericRow.of(5, Timestamp.fromEpochMillis(-1212, nanos),
          Timestamp.fromEpochMillis(-1789, precision > 3 ? 654321 : 0)));
      commit.commit(1, writer.prepareCommit(true, 1));
    }
    var read = table.newReadBuilder();
    var output = LogicalTypeConversion.toLogicalType(type);
    int observed = 0;
    for (var selected : read.newStreamScan().plan().splits()) {
      var split = (DataSplit) selected;
      var expected = new ArrayList<String>();
      try (var reader = read.newRead().createReader(split)) {
        org.apache.paimon.reader.RecordReader.RecordIterator<org.apache.paimon.data.InternalRow> batch;
        while ((batch = reader.readBatch()) != null) {
          org.apache.paimon.data.InternalRow row;
          while ((row = batch.next()) != null) {
            expected.add(row.getInt(0) + ":" + timestamp(row, 1, precision)
                + ":" + timestamp(row, 2, precision));
          }
          batch.releaseBatch();
        }
      }
      var actual = new ArrayList<String>();
      try (var reader = new PaimonRustReader(table, split, output, 2, true)) {
        org.apache.arrow.vector.VectorSchemaRoot batch;
        while ((batch = reader.next()) != null) {
          try (var root = batch) {
            var id = (org.apache.arrow.vector.IntVector) root.getVector(0);
            var ts = new TimestampAccessor(root.getVector(1));
            var ltz = new TimestampAccessor(root.getVector(2));
            for (int row = 0; row < root.getRowCount(); row++) {
              actual.add(id.get(row) + ":" + timestamp(ts, row)
                  + ":" + timestamp(ltz, row));
              observed++;
            }
          }
        }
        assertTrue(reader.filesOpened() > 0, "must read real native files");
      }
      expected.sort(String::compareTo);
      actual.sort(String::compareTo);
      assertEquals(expected, actual);
    }
    assertEquals(5, observed);
    assertEquals("", NativePaimon.liveNativeHandles());
  }

  @ParameterizedTest
  @ValueSource(strings = {"parquet", "orc"})
  void nestedTimestampLeavesPreserveTheirRuntimeStorage(String format) throws Exception {
    var type = new RowType(List.of(
        new DataField(0, "id", DataTypes.INT().notNull()),
        new DataField(1, "nested", DataTypes.ROW(
            DataTypes.FIELD(2, "ts", DataTypes.TIMESTAMP(0)),
            DataTypes.FIELD(3, "ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)))),
        new DataField(4, "items", DataTypes.ARRAY(DataTypes.TIMESTAMP(0)))));
    var table = PaimonMergeEngineTest.table(
        Map.of("bucket", "1", "file.format", format, "write-only", "true"), type);
    var builder = table.newStreamWriteBuilder().withCommitUser("nested-fractions");
    try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
      writer.write(GenericRow.of(1,
          GenericRow.of(Timestamp.fromEpochMillis(1700000000212L), Timestamp.fromEpochMillis(-1)),
          new org.apache.paimon.data.GenericArray(new Object[] {
              Timestamp.fromEpochMillis(1700000000789L), null})));
      writer.write(GenericRow.of(2, null, null));
      commit.commit(1, writer.prepareCommit(true, 1));
    }
    var read = table.newReadBuilder();
    PaimonSourceReadTest.assertRead(table, read, read.newStreamScan().plan().splits(),
        format.equals("parquet"));
  }

  @ParameterizedTest
  @CsvSource({"parquet,0", "orc,0", "parquet,6", "orc,6"})
  void firstRowCompactionPreservesPersistedRuntimeFractions(String format, int precision)
      throws Exception {
    var type = new RowType(List.of(
        new DataField(0, "id", DataTypes.INT().notNull()),
        new DataField(1, "ts", DataTypes.TIMESTAMP(precision)),
        new DataField(2, "ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(precision))));
    var table = PaimonMergeEngineTest.table(Map.of("bucket", "1", "file.format", format,
        "merge-engine", "first-row", "write-only", "true"), type);
    var builder = table.newStreamWriteBuilder().withCommitUser("first-row-fractions");
    try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
      for (int checkpoint = 1; checkpoint <= 2; checkpoint++) {
        writer.write(GenericRow.of(1, Timestamp.fromEpochMillis(1700000000212L,
            precision > 3 ? 345678 : 0),
            Timestamp.fromEpochMillis(-1212, precision > 3 ? 654321 : 0)));
        writer.write(GenericRow.of(2, null, Timestamp.fromEpochMillis(-1)));
        commit.commit(checkpoint, writer.prepareCommit(true, checkpoint));
      }
    }
    var files = table.store().newScan().plan().files().stream()
        .map(org.apache.paimon.manifest.ManifestEntry::file)
        .collect(java.util.stream.Collectors.toList());
    assertTrue(files.size() >= 2);
    var sections = new org.apache.paimon.mergetree.compact.IntervalPartition(
        files, PaimonVersion.keyComparator(table)).partition();
    var selected = table.copy(Map.of("write-only", "false"));
    var store = (org.apache.paimon.KeyValueFileStore) selected.store();
    var write = store.newWrite("compact-fractions");
    var spillPath = java.nio.file.Files.createTempDirectory("timestamp-compact");
    try (var spill = org.apache.paimon.disk.IOManager.create(spillPath.toString());
        AutoCloseable close = write::close) {
      write.withIOManager(spill);
      var method = org.apache.paimon.operation.AbstractFileStoreWrite.class.getDeclaredMethod(
          "getWriterWrapper", org.apache.paimon.data.BinaryRow.class, int.class);
      method.setAccessible(true);
      var container = (org.apache.paimon.operation.AbstractFileStoreWrite.WriterContainer<?>)
          method.invoke(write, org.apache.paimon.data.BinaryRow.EMPTY_ROW, 0);
      var manager = NativePaimonMaintenance.field(org.apache.paimon.mergetree.MergeTreeWriter.class,
          "compactManager").get(container.writer);
      var stock = (org.apache.paimon.mergetree.compact.CompactRewriter)
          NativePaimonMaintenance.field(org.apache.paimon.mergetree.compact.MergeTreeCompactManager.class,
              "rewriter").get(manager);
      int level = selected.coreOptions().numLevels() - 1;
      var expected = stock.rewrite(level, true, sections);
      var counters = new NativePaimonCompactRewriter.Counters(
          new org.apache.flink.metrics.groups.UnregisteredMetricsGroup());
      var nativeRewrite = new NativePaimonCompactRewriter(selected,
          org.apache.paimon.data.BinaryRow.EMPTY_ROW, 0, stock, counters);
      var actual = nativeRewrite.rewrite(level, true, sections);
      assertNull(nativeRewrite.fallbackReason);
      assertEquals(1, counters.nativeGroups.getCount());
      assertEquals(0, counters.stockGroups.getCount());
      assertFalse(actual.after().isEmpty());
      assertEquals(PaimonCompactionMergeEngineTest.physical(table, expected.after()),
          PaimonCompactionMergeEngineTest.physical(table, actual.after()));
    }
    assertEquals("", NativePaimon.liveNativeHandles());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void mixedFormatsPreserveOrcNanosAndGuardWideParquetValues(boolean wide) throws Exception {
    var type = new RowType(List.of(
        new DataField(0, "id", DataTypes.INT().notNull()),
        new DataField(1, "ts", DataTypes.TIMESTAMP(6)),
        new DataField(2, "ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))));
    var table = PaimonMergeEngineTest.table(
        Map.of("bucket", "1", "file.format", "orc", "write-only", "true"), type);
    write(table, 1, GenericRow.of(1, Timestamp.fromEpochMillis(-1212, 345678),
        Timestamp.fromEpochMillis(1700000000789L, 654321)), GenericRow.of(2, null, null));
    var parquet = table.copy(Map.of("file.format", "parquet"));
    var value = Timestamp.fromLocalDateTime(java.time.LocalDateTime.of(
        wide ? 9999 : 2026, 10, 10, 3, 4, 5, 123456000));
    write(parquet, 2, GenericRow.of(2, value, value), GenericRow.of(3, null, null));
    var files = table.store().newScan().plan().files().stream()
        .map(org.apache.paimon.manifest.ManifestEntry::file)
        .collect(java.util.stream.Collectors.toList());
    assertTrue(files.stream().anyMatch(file -> file.fileFormat().equals("orc")));
    assertTrue(files.stream().anyMatch(file -> file.fileFormat().equals("parquet")));
    var mixed = split(table, files, false);
    assertEquals(!wide, PaimonRustReader.supports(table, files));
    assertSourceRead(table, mixed, !wide);
    var parquetFiles = files.stream().filter(file -> file.fileFormat().equals("parquet"))
        .collect(java.util.stream.Collectors.toList());
    assertTrue(PaimonRustReader.supports(table, parquetFiles),
        "Parquet-only reads retain their full microsecond range");
    assertSourceRead(table, split(table, parquetFiles, true), true);
    assertEquals("", NativePaimon.liveNativeHandles());
  }

  private static void write(org.apache.paimon.table.FileStoreTable table, int checkpoint,
      GenericRow... rows) throws Exception {
    var builder = table.newStreamWriteBuilder().withCommitUser("mixed-runtime-fractions");
    try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
      for (var row : rows) writer.write(row);
      commit.commit(checkpoint, writer.prepareCommit(true, checkpoint));
    }
  }

  private static DataSplit split(org.apache.paimon.table.FileStoreTable table,
      List<org.apache.paimon.io.DataFileMeta> files, boolean raw) {
    return DataSplit.builder().withPartition(org.apache.paimon.data.BinaryRow.EMPTY_ROW)
        .withBucket(0).withBucketPath(table.store().pathFactory()
            .bucketPath(org.apache.paimon.data.BinaryRow.EMPTY_ROW, 0).toString())
        .withDataFiles(files).isStreaming(false).rawConvertible(raw).build();
  }

  private static void assertSourceRead(org.apache.paimon.table.FileStoreTable table,
      DataSplit split, boolean nativeRead) throws Exception {
    var read = table.newReadBuilder();
    var expected = new ArrayList<String>();
    try (var reader = read.newRead().createReader(split)) {
      org.apache.paimon.reader.RecordReader.RecordIterator<org.apache.paimon.data.InternalRow> batch;
      while ((batch = reader.readBatch()) != null) {
        org.apache.paimon.data.InternalRow row;
        while ((row = batch.next()) != null) expected.add(row.getInt(0) + ":"
            + timestamp(row, 1, 6) + ":" + timestamp(row, 2, 6));
        batch.releaseBatch();
      }
    }
    assertFalse(expected.isEmpty());
    for (int skip : new int[] {0, 1, expected.size()}) {
      var actual = new ArrayList<String>();
      try (var reader = new NativePaimonSplitReader(table, read, read.newRead(), 2, -1)) {
        reader.handleSplitsChanges(new org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition<>(
            List.of(new org.apache.paimon.flink.source.FileStoreSourceSplit("mixed", split, skip))));
        boolean finished = false;
        while (!finished) {
          var fetched = reader.fetch();
          if (fetched.nextSplit() != null) {
            tech.streamfusion.operator.NativeSourceRecord record;
            while ((record = fetched.nextRecordFromSplit()) != null) {
              try (var root = record.batch().root()) {
                var ids = (org.apache.arrow.vector.IntVector) root.getVector(0);
                var ts = new TimestampAccessor(root.getVector(1));
                var ltz = new TimestampAccessor(root.getVector(2));
                for (int row = 0; row < root.getRowCount(); row++) actual.add(ids.get(row) + ":"
                    + timestamp(ts, row) + ":" + timestamp(ltz, row));
              }
              assertEquals(skip + actual.size(), record.nextOffset());
            }
          }
          finished = !fetched.finishedSplits().isEmpty();
          fetched.recycle();
        }
        assertEquals(nativeRead, reader.nativeFilesRead() > 0 || reader.nativeSnapshotsRead() > 0);
      }
      assertEquals(expected.subList(skip, expected.size()), actual);
    }
  }

  private static String timestamp(org.apache.paimon.data.InternalRow row, int column, int precision) {
    if (row.isNullAt(column)) return "null";
    var value = row.getTimestamp(column, precision);
    return value.getMillisecond() + "/" + value.getNanoOfMillisecond();
  }

  private static String timestamp(TimestampAccessor values, int row) {
    if (values.isNull(row)) return "null";
    var value = values.getTimestamp(row);
    return value.getMillisecond() + "/" + value.getNanoOfMillisecond();
  }
}
