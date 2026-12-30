package tech.streamfusion.hudi;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.api.common.io.DefaultInputSplitAssigner;
import org.apache.flink.api.common.io.RichInputFormat;
import org.apache.flink.api.common.io.statistics.BaseStatistics;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.GenericInputSplit;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.table.HoodieTableSource;
import org.apache.hudi.table.lookup.HoodieLookupFunction;
import org.apache.hudi.table.lookup.HoodieLookupTableReader;
import org.apache.hudi.table.lookup.LookupRuntimeProviderFactory;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.ArrowReader;

/** Populates Hudi's lookup cache through Arrow while retaining its refresh and async policies. */
public final class NativeHudiLookup implements LookupTableSource {
  private final HoodieTableSource table;
  private final RowType output;

  private NativeHudiLookup(HoodieTableSource table, RowType output) {
    this.table = table;
    this.output = output;
  }

  public static NativeHudiLookup forTable(HoodieTableSource table, RowType output) {
    var conf = table.getConf();
    if (table.getMetaClient() == null
        || table.getMetaClient().getTableType() != HoodieTableType.COPY_ON_WRITE
        || !FlinkOptions.QUERY_TYPE_SNAPSHOT.equals(conf.get(FlinkOptions.QUERY_TYPE))
        || conf.get(FlinkOptions.READ_AS_STREAMING)
        || !HudiRs.isLoaded()
        || !HudiRs.supportsArrowTypes(output)) return null;
    try {
      NativeHudiSource.validate(table, output);
      return new NativeHudiLookup((HoodieTableSource) table.copy(), output);
    } catch (IllegalArgumentException | LinkageError unavailable) {
      return null;
    }
  }

  @Override
  public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
    var conf = table.getConf();
    var source = table;
    var rowType = output;
    var keys =
        java.util.Arrays.stream(context.getKeys())
            .mapToInt(
                path -> {
                  if (path.length != 1)
                    throw new IllegalArgumentException("Hudi lookup needs top-level keys");
                  return path[0];
                })
            .toArray();
    return LookupRuntimeProviderFactory.create(
        new HoodieLookupFunction(
            new HoodieLookupTableReader(() -> new BaseFileFormat(source, rowType), conf),
            output,
            keys,
            conf.get(FlinkOptions.LOOKUP_JOIN_CACHE_TTL),
            conf),
        conf.get(FlinkOptions.LOOKUP_ASYNC),
        conf.get(FlinkOptions.LOOKUP_ASYNC_THREAD_NUMBER));
  }

  @Override
  public NativeHudiLookup copy() {
    return new NativeHudiLookup((HoodieTableSource) table.copy(), output);
  }

  @Override
  public String asSummaryString() {
    return "Hudi Arrow lookup";
  }

  private static final class BaseFileFormat extends RichInputFormat<RowData, GenericInputSplit> {
    private final HoodieTableSource table;
    private final RowType output;
    private transient HoodieTableMetaClient meta;
    private transient List<String> files;
    private transient HudiRs.Reader reader;
    private transient VectorSchemaRoot root;
    private transient ArrowReader rows;
    private int row;

    BaseFileFormat(HoodieTableSource table, RowType output) {
      this.table = table;
      this.output = output;
    }

    @Override
    public GenericInputSplit[] createInputSplits(int ignored) {
      meta = table.getMetaClient();
      meta.reloadActiveTimeline();
      files =
          table.getBaseFileOnlyFileSlices(meta).stream()
              .map(slice -> slice.getBaseFile().get().getPath())
              .collect(Collectors.toList());
      int splits = Math.max(1, files.size());
      return java.util.stream.IntStream.range(0, splits)
          .mapToObj(index -> new GenericInputSplit(index, splits))
          .toArray(GenericInputSplit[]::new);
    }

    @Override
    public void open(GenericInputSplit split) throws IOException {
      if (files.isEmpty()) return;
      reader =
          new HudiRs.Reader(
              Map.of(
                  "baseUri", HudiRs.baseUri(meta.getStorage(), meta.getBasePath()),
                  "options", HudiRs.options(meta.getTableConfig()),
                  "baseFile",
                      HudiRs.relative(
                          meta.getBasePath().toString(), files.get(split.getSplitNumber())),
                  "logs", List.of(),
                  "projection", output.getFieldNames(),
                  "rows", 4096,
                  "readOptimized", true),
              HudiTypes.encoderSchema(output),
              ArrowConversion.toArrowSchema(output),
              meta.getStorage(),
              meta.getBasePath());
    }

    @Override
    public boolean reachedEnd() throws IOException {
      while (reader != null && (root == null || row == root.getRowCount())) {
        closeBatch();
        root = reader.next();
        if (root == null) {
          reader.close();
          reader = null;
          return true;
        }
        rows = ArrowConversion.createArrowReader(root, output);
        row = 0;
      }
      return root == null;
    }

    @Override
    public RowData nextRecord(RowData reuse) throws IOException {
      return reachedEnd() ? null : rows.read(row++);
    }

    @Override
    public void close() throws IOException {
      try {
        closeBatch();
      } finally {
        if (reader != null) {
          reader.close();
          reader = null;
        }
      }
    }

    private void closeBatch() {
      if (root != null) {
        root.close();
        root = null;
        rows = null;
      }
    }

    @Override
    public void configure(Configuration parameters) {}

    @Override
    public BaseStatistics getStatistics(BaseStatistics cached) {
      return null;
    }

    @Override
    public DefaultInputSplitAssigner getInputSplitAssigner(GenericInputSplit[] splits) {
      return new DefaultInputSplitAssigner(splits);
    }
  }
}
