package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.airlift.tpch.TpchTable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.hudi.common.util.ParquetUtils;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.util.StreamerUtil;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** The unchanged TPC-H queries with stock-created Hudi inputs and committed Hudi outputs. */
@EnabledIfEnvironmentVariable(named = "SF_TPCH", matches = "true")
final class HudiTpchBenchmark extends TpchBenchmark {
  private TableEnvironment verifier;
  private int parallelism;

  @Override
  String inputFormat() {
    return "hudi";
  }

  @Override
  long nativeSourceRows(RecoveryExecutionMetrics metrics, String job) {
    return metrics.counterValue(job, "nativeHudiRows");
  }

  @Override
  Path prepareInput(
      Path root,
      Path csv,
      Configuration config,
      int parallelism,
      String format,
      Map<String, Object> report)
      throws Exception {
    Path data = root.resolve(csv.getFileName().toString().replace("data-sf-", "data-hudi-sf-"));
    Path ready = data.resolve("input-manifest");
    String csvFingerprint = hashFile(csv.resolve("manifest.json"));
    String fingerprint = csvFingerprint + "\n" + parallelism;
    Files.createDirectories(data);
    if (Files.exists(ready)) {
      assertEquals(fingerprint, Files.readString(ready));
    } else {
      try (var contents = Files.list(data)) {
        assertTrue(contents.findAny().isEmpty(), "Incomplete Hudi input in " + data);
      }
      var loader = super.environment(false, config, parallelism, csv, "csv");
      for (TpchTable<?> table : TpchTable.getTables()) {
        String name = table.getTableName();
        System.out.println("[hudi-load] " + name);
        loader.executeSql(ddl("load_" + name, columns(table), data.resolve(name), parallelism));
        var insert = loader.executeSql("INSERT INTO load_" + name + " SELECT * FROM " + name);
        insert.await();
        insert.getJobClient().orElseThrow().getJobExecutionResult().get();
      }
      Files.writeString(ready, fingerprint);
    }
    var manifest = new ObjectMapper().readTree(csv.resolve("manifest.json").toFile());
    var inputs = new LinkedHashMap<String, Object>();
    for (TpchTable<?> table : TpchTable.getTables()) {
      String name = table.getTableName();
      var metadata = inspect(data.resolve(name));
      assertEquals(manifest.get(name).get("rows").longValue(), metadata.get("committedRows"), name);
      assertEquals(0L, metadata.get("nativeOutputFiles"), name);
      inputs.put(name, metadata);
    }
    report.put("hudiInputs", inputs);
    report.put("sourceCsvManifestSha256", csvFingerprint);
    report.put(
        "sink", "Unpartitioned COW Hudi with commit inside timing and stock readback outside");
    report.put("resultOrderValidation", "Complete row multiset of committed Hudi results");
    return data;
  }

  @Override
  TableEnvironment environment(
      boolean nativeRun, Configuration config, int parallelism, Path path, String format)
      throws Exception {
    if (!format.equals("hudi"))
      return super.environment(nativeRun, config, parallelism, path, format);
    this.parallelism = parallelism;
    var options = new Configuration(config);
    options.setString("streamfusion.native.enabled", Boolean.toString(nativeRun));
    options.setString("parallelism.default", Integer.toString(parallelism));
    var sql = NativePlannerTestEnvironment.createBatch(options);
    for (TpchTable<?> table : TpchTable.getTables()) {
      String name = table.getTableName();
      sql.executeSql(ddl(name, columns(table), path.resolve(name), parallelism));
    }
    if (!nativeRun) verifier = sql;
    return sql;
  }

  @Override
  QueryRun executeQuery(
      TableEnvironment environment, String sql, Path root, int number, int trial, boolean nativeRun)
      throws Exception {
    var schema = environment.sqlQuery(sql).getResolvedSchema();
    var columns = new ArrayList<String>();
    var names = new ArrayList<String>();
    for (int i = 0; i < schema.getColumnCount(); i++) {
      names.add("c" + i);
      columns.add(
          names.get(i)
              + " "
              + schema.getColumnDataTypes().get(i).getLogicalType().asSerializableString());
    }
    String name = "hudi_result_q" + number + (nativeRun ? "_native_" : "_stock_") + (trial + 100);
    Path path = root.resolve("hudi-results").resolve(name);
    assertFalse(Files.exists(path), "Output path already exists: " + path);
    String create =
        ddl(name, "result_key BIGINT NOT NULL," + String.join(",", columns), path, parallelism);
    environment.executeSql(create);
    if (environment != verifier) verifier.executeSql(create);
    try {
      // An append without deduplication still requires a non-null Hudi key. For example,
      // Q17 can return a single NULL at small scale.
      String insert =
          "INSERT INTO "
              + name
              + " SELECT CAST(1 AS BIGINT), answer.* FROM ("
              + sql.strip().replaceFirst(";$", "")
              + ") AS answer";
      String plan = environment.explainSql(insert);
      assertEquals(nativeRun, plan.contains("NativeConnectorSink"), plan);
      long started = System.nanoTime();
      var result = environment.executeSql(insert);
      result.await();
      var client = result.getJobClient().orElseThrow();
      long runtime = client.getJobExecutionResult().get().getNetRuntime();
      long nanos = System.nanoTime() - started;
      var read = verifier.executeSql("SELECT " + String.join(",", names) + " FROM " + name);
      assertEquals(schema.getColumnDataTypes(), read.getResolvedSchema().getColumnDataTypes());
      var rows = new ArrayList<String>();
      try (var it = read.collect()) {
        while (it.hasNext()) rows.add(it.next().toString());
      }
      read.getJobClient().orElseThrow().getJobExecutionResult().get();
      rows.sort(String::compareTo);
      var details = inspect(path);
      long files = details.get("outputFiles");
      assertEquals((long) rows.size(), details.get("committedRows"));
      assertEquals(nativeRun ? files : 0, details.get("nativeOutputFiles"));
      return new QueryRun(
          schema.toPhysicalRowDataType().toString(),
          rows,
          client,
          runtime,
          nanos,
          new LinkedHashMap<>(details));
    } finally {
      if (environment != verifier) verifier.executeSql("DROP TABLE " + name);
      environment.executeSql("DROP TABLE " + name);
      if (Files.exists(path)) removeGenerated(path);
    }
  }

  private static Map<String, Long> inspect(Path path) throws Exception {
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

  private static String ddl(String name, String columns, Path path, int parallelism) {
    String recordKey = columns.substring(0, columns.indexOf(' '));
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
        + "','hoodie.populate.meta.fields'='false','hoodie.parquet.compression.codec'='snappy')";
  }
}
