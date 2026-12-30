package tech.streamfusion.hudi;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.source.reader.BatchRecords;
import org.apache.hudi.source.reader.function.SplitReaderFunction;
import org.apache.hudi.source.split.HoodieCdcSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplit;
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
  private transient HudiRs.Reader nativeReader;
  private long skip;

  HudiSplitReader(Configuration conf, RowType output, int rows, HudiReadBatches batches) {
    this(conf, output, rows, batches, null);
  }

  HudiSplitReader(
      Configuration conf, RowType output, int rows, HudiReadBatches batches, String morSchema) {
    this.conf = conf;
    this.output = output;
    this.rows = rows;
    this.batches = batches;
    this.morSchema = morSchema;
  }

  @Override
  public void open(HoodieSourceSplit split) {
    closeCurrentSplit();
    try {
      skip = split.getConsumed();
      openNative(split);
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

  private void openNative(HoodieSourceSplit split) throws IOException {
    boolean streaming = conf.get(FlinkOptions.READ_AS_STREAMING);
    boolean changelog =
        usesNativeChangelog()
            || morSchema != null && streaming && OptionsResolver.emitChangelog(conf);
    var range = split.getInstantRange();
    var meta = StreamerUtil.metaClientForReader(conf, HadoopConfigurations.getHadoopConf(conf));
    String root = meta.getBasePath().toString();
    var options = HudiRs.options(meta.getTableConfig());
    if (split.getLatestCommit() != null && !split.getLatestCommit().isEmpty()) {
      options.put("hoodie.read.end.timestamp", split.getLatestCommit());
    }
    var request =
        new java.util.HashMap<String, Object>(
            Map.of(
                "baseUri", HudiRs.baseUri(meta.getStorage(), meta.getBasePath()),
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
        value -> {
          if (value instanceof InstantRange.ExactMatchRange) {
            request.put("instants", ((InstantRange.ExactMatchRange) value).getInstants());
          } else {
            var instants =
                java.util.stream.Stream.concat(
                    meta.getCommitsTimeline().filterCompletedInstants().getInstantsAsStream(),
                    meta.getArchivedTimeline().filterCompletedInstants().getInstantsAsStream());
            request.put(
                "instants",
                instants
                    .map(instant -> instant.requestedTime())
                    .filter(value::isInRange)
                    .distinct()
                    .collect(Collectors.toList()));
          }
        });
    var physical =
        morSchema == null
            ? output
            : HoodieSchemaConverter.convertToRowType(
                org.apache.hudi.common.schema.HoodieSchema.parse(morSchema));
    nativeReader =
        new HudiRs.Reader(
            request,
            HudiTypes.encoderSchema(physical),
            tech.streamfusion.arrow.ArrowConversion.toArrowSchema(output),
            meta.getStorage(),
            meta.getBasePath());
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
        VectorSchemaRoot root = nativeReader.next();
        if (root == null) {
          if (skip != 0)
            throw new IOException("Invalid restored Hudi row offset " + split.getConsumed());
          return null;
        }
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
      if (nativeReader != null) nativeReader.close();
    } catch (Exception failure) {
      throw new org.apache.hudi.exception.HoodieException(
          "Cannot close Hudi split reader", failure);
    } finally {
      nativeReader = null;
    }
  }

  @Override
  public void close() {
    closeCurrentSplit();
  }
}
