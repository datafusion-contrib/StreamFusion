package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.configuration.Configuration;
import org.apache.hudi.common.util.ParquetUtils;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.util.StreamerUtil;

final class HudiBenchmarkTables {
  private HudiBenchmarkTables() {}

  static Map<String, Long> inspect(Path path) throws Exception {
    var hudi = new Configuration();
    hudi.set(FlinkOptions.PATH, path.toUri().toString());
    var meta = StreamerUtil.createMetaClient(hudi);
    long files = 0;
    long nativeFiles = 0;
    long rows = 0;
    try (var listing = Files.list(path)) {
      for (var file :
          listing.filter(p -> p.toString().endsWith(".parquet")).collect(Collectors.toList())) {
        var footer = ParquetUtils.readMetadata(meta.getStorage(), new StoragePath(file.toUri()));
        files++;
        if (footer.getFileMetaData().getCreatedBy().contains("parquet-rs")) nativeFiles++;
        rows += footer.getBlocks().stream().mapToLong(block -> block.getRowCount()).sum();
      }
    }
    if (rows > 0)
      assertTrue(meta.getCommitsTimeline().filterCompletedInstants().lastInstant().isPresent());
    return Map.of("outputFiles", files, "nativeOutputFiles", nativeFiles, "committedRows", rows);
  }

  static String ddl(String name, String columns, Path path, int parallelism, String recordKey) {
    return "CREATE TABLE "
        + name
        + " ("
        + columns
        + ") WITH ('connector'='hudi','path'='"
        + path.toUri().toASCIIString().replace("'", "''")
        + "','table.type'='COPY_ON_WRITE','write.operation'='insert',"
        + "'write.tasks'='"
        + parallelism
        + "','read.tasks'='"
        + parallelism
        + "',"
        + "'read.source-v2.enabled'='true','write.buffer.type'='NONE','metadata.enabled'='false',"
        + "'write.insert.deduplicate'='false','hoodie.datasource.write.recordkey.field'='"
        + recordKey
        + "','hoodie.populate.meta.fields'='true','cdc.enabled'='false','hoodie.parquet.compression.codec'='snappy')";
  }
}
