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
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.arrow.TimestampAccessor;

class PaimonRuntimeTimestampReadTest {
  static Stream<Arguments> formatsAndPrecisions() {
    return Stream.of("parquet", "orc").flatMap(format ->
        Stream.of(0, 1, 2, 3, 6, 9).map(precision -> Arguments.of(format, precision)));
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
      int nanos = precision == 9 ? 345678 : precision > 3 ? 345000 : 0;
      writer.write(GenericRow.of(1, Timestamp.fromEpochMillis(1700000000212L, nanos),
          Timestamp.fromEpochMillis(1700000000789L, nanos)));
      writer.write(GenericRow.of(2, Timestamp.fromEpochMillis(-1), Timestamp.fromEpochMillis(-212)));
      writer.write(GenericRow.of(3, null, null));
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
    assertEquals(3, observed);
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
  @ValueSource(strings = {"parquet", "orc"})
  void firstRowCompactionPreservesPersistedRuntimeFractions(String format) throws Exception {
    var type = new RowType(List.of(
        new DataField(0, "id", DataTypes.INT().notNull()),
        new DataField(1, "ts", DataTypes.TIMESTAMP(0)),
        new DataField(2, "ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(0))));
    var table = PaimonMergeEngineTest.table(Map.of("bucket", "1", "file.format", format,
        "merge-engine", "first-row", "write-only", "true"), type);
    var builder = table.newStreamWriteBuilder().withCommitUser("first-row-fractions");
    try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
      for (int checkpoint = 1; checkpoint <= 2; checkpoint++) {
        writer.write(GenericRow.of(1, Timestamp.fromEpochMillis(1700000000212L),
            Timestamp.fromEpochMillis(-212)));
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
