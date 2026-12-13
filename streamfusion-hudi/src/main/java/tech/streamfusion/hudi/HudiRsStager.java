package tech.streamfusion.hudi;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hudi.client.HoodieFlinkWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieDeltaWriteStat;
import org.apache.hudi.common.model.HoodiePartitionMetadata;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.IOType;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.action.commit.BucketInfo;
import org.apache.hudi.table.action.commit.BucketType;
import org.apache.hudi.table.marker.WriteMarkersFactory;
import org.apache.hudi.util.FlinkTaskContextSupplier;

/** Keeps attempt-local output paths while Hudi owns bucket selection and commit publication. */
final class HudiRsStager {
  private static final class Staged {
    final String path;
    final int version;

    Staged(String path, int version) {
      this.path = path;
      this.version = version;
    }
  }

  private final HoodieFlinkWriteClient<?> client;
  private final Schema schema;
  private final String base;
  private final Map<String, String> options;
  private final int task;
  private final String token;
  private final boolean mor;
  private final boolean precombine;
  private final Map<Pair<String, String>, Staged> outputs = new HashMap<>();
  private String instant;

  HudiRsStager(
      HoodieFlinkWriteClient<?> client,
      Schema schema,
      org.apache.hudi.common.table.HoodieTableMetaClient meta,
      FlinkTaskContextSupplier context,
      boolean mor,
      boolean precombine) {
    this.client = client;
    this.schema = schema;
    this.base = meta.getBasePath().toString();
    this.options = options(meta, client);
    this.task = context.getPartitionIdSupplier().get();
    this.token =
        FSUtils.makeWriteToken(
            task, context.getStageIdSupplier().get(), context.getAttemptIdSupplier().get());
    this.mor = mor;
    this.precombine = precombine;
  }

  private static Map<String, String> options(
      org.apache.hudi.common.table.HoodieTableMetaClient meta, HoodieFlinkWriteClient<?> client) {
    var options = new TreeMap<>(HudiRs.options(meta.getTableConfig()));
    HudiRs.options(client.getConfig())
        .forEach(
            (key, value) -> {
              if (key.startsWith("hoodie.parquet.") || key.startsWith("hoodie.logfile."))
                options.put(key, value);
            });
    options.put("hoodie.record.merge.mode", meta.getTableConfig().getRecordMergeMode().name());
    return options;
  }

  @FunctionalInterface
  interface Payload {
    boolean write(HudiRs.Writer writer, boolean insertOnly) throws IOException;
  }

  List<WriteStatus> flush(String time, BucketInfo bucket, Payload payload) throws IOException {
    if (!time.equals(instant)) {
      outputs.clear();
      instant = time;
    }
    var partition = bucket.getPartitionPath();
    var fileId = bucket.getFileIdPrefix();
    var group = Pair.of(partition, fileId);
    var previous = outputs.get(group);
    var table = client.getHoodieTable();
    String baseFile = null;
    if (!mor) {
      if (previous != null) {
        baseFile = previous.path;
      } else if (bucket.getBucketType() == BucketType.UPDATE) {
        var found = table.getBaseFileOnlyView().getLatestBaseFile(partition, fileId);
        if (!found.isPresent()) throw new IOException("No Hudi base file for bucket " + group);
        baseFile = HudiRs.relative(base, found.get().getPath());
      }
    }
    var creating = !mor && baseFile == null;
    var insertOnly = creating && !precombine;
    int version = previous == null ? 1 : previous.version + 1;
    var mode = mor ? "append" : insertOnly ? "create" : creating ? "merge-empty" : "merge";
    var logs = mor && previous != null ? List.of(previous.path) : List.<String>of();
    try (var writer = open(time, partition, fileId, mode, baseFile, logs, version)) {
      var path = writer.path();
      if (!payload.write(writer, insertOnly)) return List.of();
      HoodieWriteStat stat =
          mor ? writer.finish(HoodieDeltaWriteStat.class) : writer.finish(HoodieWriteStat.class);
      if (stat == null) return List.of();
      if (mor) {
        boolean inserting = bucket.getBucketType() == BucketType.INSERT;
        stat.setNumInserts(inserting ? stat.getNumWrites() : 0);
        stat.setNumUpdateWrites(inserting ? 0 : stat.getNumWrites());
      }
      outputs.put(group, new Staged(path, version));
      return List.of(status(stat));
    }
  }

  HudiRs.Writer openCreate(String time, String partition, String fileId) throws IOException {
    return open(time, partition, fileId, "create", null, List.of(), 1);
  }

  static WriteStatus status(HoodieWriteStat stat) {
    var status = new WriteStatus();
    status.setStat(stat);
    return status;
  }

  private HudiRs.Writer open(
      String time,
      String partition,
      String fileId,
      String mode,
      String baseFile,
      List<String> logs,
      int version)
      throws IOException {
    var request = new HashMap<String, Object>();
    request.put("baseUri", new StoragePath(base).toUri().toASCIIString());
    request.put("options", options);
    request.put("instant", time);
    request.put("partition", partition);
    request.put("fileId", fileId);
    request.put("token", token);
    request.put("task", task);
    request.put("baseFile", baseFile);
    request.put("logs", logs);
    request.put("mode", mode);
    request.put("precombine", precombine);
    request.put("version", version);
    var writer = new HudiRs.Writer(request, schema);
    try {
      var table = client.getHoodieTable();
      var meta = table.getMetaClient();
      var storage = meta.getStorage();
      var basePath = meta.getBasePath();
      var partitionPath = FSUtils.constructAbsolutePath(basePath, partition);
      storage.createDirectory(partitionPath);
      var file = new StoragePath(basePath, writer.path()).getName();
      WriteMarkersFactory.get(client.getConfig().getMarkersType(), table, time)
          .createIfNotExists(partition, file, "merge".equals(mode) ? IOType.MERGE : IOType.CREATE);
      new HoodiePartitionMetadata(
              storage, time, basePath, partitionPath, table.getPartitionMetafileFormat())
          .trySave();
      return writer;
    } catch (Throwable failure) {
      writer.close();
      throw failure;
    }
  }
}
