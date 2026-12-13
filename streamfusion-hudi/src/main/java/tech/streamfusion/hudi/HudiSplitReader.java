package tech.streamfusion.hudi;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ConfigurationUtils;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.source.reader.BatchRecords;
import org.apache.hudi.source.reader.function.SplitReaderFunction;
import org.apache.hudi.source.split.HoodieCdcSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.util.HoodieSchemaConverter;
import org.apache.hudi.util.StreamerUtil;
import tech.streamfusion.operator.ArrowBatch;

/** Uses Hudi's fetcher and split lifecycle while decoding file payloads as Arrow. */
final class HudiSplitReader implements SplitReaderFunction<ArrowBatch>, AutoCloseable {
  private final Configuration conf;
  private final RowType output;
  private final int rows;
  private final HudiReadBatches batches;
  private final String morSchema;
  private final Configuration task;
  private transient HudiParquetReader reader;
  private transient HudiRs.Reader nativeReader;
  private transient HudiMorFileGroup merged;
  private transient tech.streamfusion.planner.HudiCommitFilter filter;
  private long skip;

  HudiSplitReader(Configuration conf, RowType output, int rows, HudiReadBatches batches) {
    this(conf, output, rows, batches, null, null);
  }

  HudiSplitReader(
      Configuration conf,
      RowType output,
      int rows,
      HudiReadBatches batches,
      String morSchema,
      Configuration task) {
    this.conf = conf;
    this.output = output;
    this.rows = rows;
    this.batches = batches;
    this.morSchema = morSchema;
    this.task = task;
  }

  @Override
  public void open(HoodieSourceSplit split) {
    closeCurrentSplit();
    try {
      skip = split.getConsumed();
      if (openNative(split)) return;
      if (usesNativeChangelog()) {
        throw new IOException("Admitted Hudi changelog split requires the hudi-rs reader");
      }
      if (morSchema != null) {
        merged =
            new HudiMorFileGroup(
                conf,
                split,
                morSchema,
                output,
                Path.of(ConfigurationUtils.splitPaths(task.get(CoreOptions.TMP_DIRS))[0]),
                rows);
        return;
      }
      if (!split.getBasePath().isPresent()
          || (split.getLogPaths().isPresent() && !split.getLogPaths().get().isEmpty()))
        throw new IllegalArgumentException("Hudi native COW reads require a base-file-only split");
      var meta = StreamerUtil.metaClientForReader(conf, HadoopConfigurations.getHadoopConf(conf));
      RowType physical = output;
      if (split.getInstantRange().isPresent()) {
        var fields = new java.util.ArrayList<>(output.getFields());
        fields.add(
            new RowType.RowField(
                "_hoodie_commit_time",
                new org.apache.flink.table.types.logical.VarCharType(Integer.MAX_VALUE)));
        physical = new RowType(fields);
        filter =
            new tech.streamfusion.planner.HudiCommitFilter(
                split.getInstantRange().get(), output.getFieldNames());
      }
      reader =
          new HudiParquetReader(
              meta.getStorage(), new StoragePath(split.getBasePath().get()), physical, rows);
    } catch (Throwable failure) {
      try {
        closeCurrentSplit();
      } catch (Throwable closing) {
        failure.addSuppressed(closing);
      }
      if (failure instanceof IOException) throw new UncheckedIOException((IOException) failure);
      if (failure instanceof Error) throw (Error) failure;
      throw (RuntimeException) failure;
    }
  }

  private boolean openNative(HoodieSourceSplit split) throws IOException {
    String base = conf.get(FlinkOptions.PATH);
    boolean streaming = conf.get(FlinkOptions.READ_AS_STREAMING);
    boolean changelog = usesNativeChangelog();
    var range = split.getInstantRange();
    if (base == null
        || morSchema != null && streaming && !changelog
        || range.isPresent() && !(range.get() instanceof InstantRange.ExactMatchRange)
        || !HudiRs.supportsStorage(base)
        || !HudiRs.supportsArrowTypes(output)) return false;
    var meta = StreamerUtil.metaClientForReader(conf, HadoopConfigurations.getHadoopConf(conf));
    base = meta.getBasePath().toString();
    final String root = base;
    var options = HudiRs.options(meta.getTableConfig());
    if (split.getLatestCommit() != null && !split.getLatestCommit().isEmpty()) {
      options.put("hoodie.read.end.timestamp", split.getLatestCommit());
    }
    var request =
        new java.util.HashMap<String, Object>(
            Map.of(
                "baseUri", meta.getBasePath().toUri().toASCIIString(),
                "options", options,
                "baseFile", split.getBasePath().map(path -> HudiRs.relative(root, path)).orElse(""),
                "logs",
                    split.getLogPaths().orElse(java.util.Collections.emptyList()).stream()
                        .map(path -> HudiRs.relative(root, path))
                        .collect(Collectors.toList()),
                "projection", output.getFieldNames(),
                "rows", rows,
                "readOptimized",
                    FlinkOptions.QUERY_TYPE_READ_OPTIMIZED.equals(
                        conf.get(FlinkOptions.QUERY_TYPE))));
    if (split instanceof HoodieCdcSourceSplit) {
      request.put("cdcSplits", HudiRs.cdcSplits(root, (HoodieCdcSourceSplit) split));
    } else if (changelog && !conf.get(FlinkOptions.CDC_ENABLED)) {
      request.put("changelogMergeType", conf.get(FlinkOptions.MERGE_TYPE));
    }
    range.ifPresent(
        value -> request.put("instants", ((InstantRange.ExactMatchRange) value).getInstants()));
    var physical =
        morSchema == null
            ? output
            : HoodieSchemaConverter.convertToRowType(
                org.apache.hudi.common.schema.HoodieSchema.parse(morSchema));
    nativeReader = new HudiRs.Reader(request, HudiTypes.encoderSchema(physical));
    return true;
  }

  private boolean usesNativeChangelog() {
    return OptionsResolver.emitChangelog(conf)
        && (conf.get(FlinkOptions.CDC_ENABLED)
            || FlinkOptions.REALTIME_SKIP_MERGE.equals(conf.get(FlinkOptions.MERGE_TYPE)));
  }

  @Override
  public BatchRecords<ArrowBatch> readBatch(
      HoodieSourceSplit split, int batchSize, BooleanSupplier wakeup) {
    try {
      while (!wakeup.getAsBoolean()) {
        VectorSchemaRoot root =
            nativeReader != null
                ? nativeReader.next()
                : merged != null ? merged.next() : reader.next();
        if (root == null) {
          if (skip != 0)
            throw new IOException("Invalid restored Hudi row offset " + split.getConsumed());
          return null;
        }
        if (filter != null) root = filter.apply(root);
        if (root.getRowCount() == 0) {
          root.close();
          continue;
        }
        if (skip >= root.getRowCount()) {
          skip -= root.getRowCount();
          root.close();
          continue;
        }
        if (skip > 0) {
          try (var original = root) {
            root = original.slice((int) skip, original.getRowCount() - (int) skip);
          }
          skip = 0;
        }
        var batch = new ArrowBatch(root);
        batches.add(batch);
        return BatchRecords.forRecords(split.splitId(), List.of(batch), split.getFileOffset(), 0);
      }
      return null;
    } catch (IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }

  @Override
  public void closeCurrentSplit() {
    try {
      org.apache.flink.util.IOUtils.closeAll(reader, merged, nativeReader);
    } catch (Exception failure) {
      throw new org.apache.hudi.exception.HoodieException(
          "Cannot close Hudi split reader", failure);
    } finally {
      reader = null;
      nativeReader = null;
      merged = null;
      if (filter != null) {
        filter.close();
        filter = null;
      }
    }
  }

  @Override
  public void close() {
    closeCurrentSplit();
  }
}
