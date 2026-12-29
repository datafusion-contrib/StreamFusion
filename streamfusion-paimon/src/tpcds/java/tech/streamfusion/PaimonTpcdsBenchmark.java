package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import tech.streamfusion.paimon.PaimonTestCompat;

@EnabledIfEnvironmentVariable(named = "SF_TPCDS", matches = "true")
class PaimonTpcdsBenchmark extends TpcdsBenchmark {
  public static void main(String[] args) throws Exception {
    if (!"true".equals(System.getenv("SF_TPCDS")))
      throw new IllegalStateException("Set SF_TPCDS=true to run the benchmark");
    new PaimonTpcdsBenchmark().fullSuite();
  }

  @Override
  String connector() {
    return "paimon";
  }

  @Override
  Class<?> connectorClass() {
    return org.apache.paimon.CoreOptions.class;
  }

  @Override
  List<String> nativeLibraries() {
    return List.of(
        "streamfusion", "streamfusion_paimon", "streamfusion_parquet", "streamfusion_orc");
  }

  @Override
  String sourceCounter() {
    return "nativePaimonSourceRows";
  }

  @Override
  long sourceFallbackRows(RecoveryExecutionMetrics metrics, String job) {
    return metrics.counterValue(job, "paimonSourceFallbackRows");
  }

  @Override
  String fixtureWriter() {
    return "released Java Paimon SDK, Snappy Parquet, outside timing";
  }

  @Override
  void writeFixture(
      TableEnvironment loader, String name, Path path, RowType type, Iterable<List<String>> rows)
      throws Exception {
    prepareOutput(path, type);
    var builder = table(path).newStreamWriteBuilder().withCommitUser("tpcds-fixture");
    try (var write = builder.newWrite();
        var commit = builder.newCommit()) {
      for (var fields : rows) {
        var row = new GenericRow(fields.size());
        for (int i = 0; i < fields.size(); i++)
          row.setField(i, value(fields.get(i), type.getTypeAt(i)));
        write.write(row);
      }
      commit.commit(1, write.prepareCommit(true, 1));
    }
  }

  private static Object value(String raw, LogicalType type) {
    if (raw == null || raw.isEmpty()) return null;
    switch (type.getTypeRoot()) {
      case BIGINT:
        return Long.parseLong(raw);
      case INTEGER:
        return Integer.parseInt(raw);
      case DATE:
        return Math.toIntExact(LocalDate.parse(raw).toEpochDay());
      case DECIMAL:
        var decimal = (DecimalType) type;
        return java.util.Objects.requireNonNull(
            Decimal.fromBigDecimal(new BigDecimal(raw), decimal.getPrecision(), decimal.getScale()),
            "Decimal overflow " + raw);
      case VARCHAR:
        return BinaryString.fromString(raw);
      default:
        throw new IllegalArgumentException("Unsupported TPC-DS fixture type " + type);
    }
  }

  @Override
  void prepareOutput(Path path, RowType type) throws Exception {
    var paimon =
        (org.apache.paimon.types.RowType)
            org.apache.paimon.flink.LogicalTypeConversion.toDataType(type);
    PaimonTestCompat.schemaManager(
            LocalFileIO.create(), new org.apache.paimon.fs.Path(path.toUri()))
        .createTable(
            new org.apache.paimon.schema.Schema(
                paimon.getFields(),
                List.of(),
                List.of(),
                Map.of(
                    "bucket",
                    "-1",
                    "file.format",
                    "parquet",
                    "file.compression",
                    "snappy",
                    "write-only",
                    "true"),
                null));
  }

  @Override
  String ddl(String name, String fields, Path path) {
    return "CREATE TABLE "
        + name
        + " ("
        + fields
        + ") WITH ('connector'='paimon','path'='"
        + path.toUri().toString().replace("'", "''")
        + "','bucket'='-1','file.format'='parquet','file.compression'='snappy','write-only'='true','sink.parallelism'='"
        + Integer.getInteger("sf.tpcds.parallelism", 2)
        + "')";
  }

  private static FileStoreTable table(Path path) {
    return FileStoreTableFactory.create(
        LocalFileIO.create(), new org.apache.paimon.fs.Path(path.toUri()));
  }

  @Override
  Map<String, Object> inspect(Path path, boolean nativeWriter) throws Exception {
    var table = table(path);
    long rows = 0;
    int files = 0;
    int nativeFiles = 0;
    var partitions = new java.util.HashSet<org.apache.paimon.data.BinaryRow>();
    var buckets = new java.util.TreeSet<Integer>();
    for (var entry : table.store().newScan().plan().files()) {
      partitions.add(entry.partition());
      buckets.add(entry.bucket());
      var file = entry.file();
      var filePath =
          new org.apache.paimon.fs.Path(
              table.store().pathFactory().bucketPath(entry.partition(), entry.bucket()),
              file.fileName());
      try (var reader = PaimonTestCompat.parquetReader(table.fileIO(), filePath, file.fileSize())) {
        if (reader.getFooter().getFileMetaData().getCreatedBy().contains("parquet-rs"))
          nativeFiles++;
      }
      rows += file.rowCount();
      files++;
    }
    assertEquals(nativeWriter ? files : 0, nativeFiles, path.toString());
    var info = new LinkedHashMap<String, Object>();
    info.put("rows", rows);
    info.put("files", files);
    info.put("nativeFiles", nativeFiles);
    info.put("partitionKeys", table.partitionKeys());
    info.put("partitionCount", partitions.size());
    info.put("buckets", buckets);
    info.put("scanSplits", table.newReadBuilder().newScan().plan().splits().size());
    info.put("bucketMode", table.bucketMode().name());
    info.put("snapshot", table.snapshotManager().latestSnapshotId());
    return info;
  }
}
