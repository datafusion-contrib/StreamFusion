package tech.streamfusion;

import java.util.Base64;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.api.common.accumulators.ListAccumulator;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import tech.streamfusion.compat.RichSinkFunction;
import tech.streamfusion.compat.SinkFunctionProvider;

/** Captures UTF-16 before result transport can serialize StringData as normalized UTF-8. */
public final class Utf16ResultTableFactory implements DynamicTableSinkFactory {
  static final String RESULTS = "json-utf16-results";
  private static final ConfigOption<Boolean> RAW_BYTES =
      ConfigOptions.key("raw-bytes").booleanType().defaultValue(false);

  @Override
  public String factoryIdentifier() { return RESULTS; }

  @Override
  public Set<ConfigOption<?>> requiredOptions() { return Set.of(); }

  @Override
  public Set<ConfigOption<?>> optionalOptions() { return Set.of(RAW_BYTES); }

  @Override
  public DynamicTableSink createDynamicTableSink(Context context) {
    var options = org.apache.flink.table.factories.FactoryUtil.createTableFactoryHelper(this, context);
    options.validate();
    return new Sink(options.getOptions().get(RAW_BYTES));
  }

  private static final class Sink implements DynamicTableSink {
    private final boolean rawBytes;

    private Sink(boolean rawBytes) { this.rawBytes = rawBytes; }

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requested) { return requested; }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
      return SinkFunctionProvider.of(new Capture(rawBytes));
    }

    @Override
    public DynamicTableSink copy() { return new Sink(rawBytes); }

    @Override
    public String asSummaryString() { return "Utf16Results"; }
  }

  private static final class Capture extends RichSinkFunction<RowData> {
    private final ListAccumulator<String> rows = new ListAccumulator<>();
    private final boolean rawBytes;

    private Capture(boolean rawBytes) { this.rawBytes = rawBytes; }

    @Override
    public void invoke(RowData value, Context context) {
      var encoded =
          new StringBuilder(value.getRowKind().shortString())
              .append(':')
              .append(value.isNullAt(0) ? "NULL" : value.getInt(0));
      for (int column = 1; column < value.getArity(); column++) {
        encoded.append(':');
        if (value.isNullAt(column)) {
          encoded.append("NULL");
        } else {
          var string = value.getString(column);
          encoded.append(
              rawBytes
                  ? Base64.getEncoder().encodeToString(string.toBytes())
                  : string
                      .toString()
                      .chars()
                      .mapToObj(Integer::toString)
                      .collect(Collectors.joining(",")));
        }
      }
      rows.add(encoded.toString());
    }

    @Override
    public void finish() { getRuntimeContext().addAccumulator(RESULTS, rows); }
  }
}
