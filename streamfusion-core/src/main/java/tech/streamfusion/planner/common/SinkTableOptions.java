package tech.streamfusion.planner.common;

import java.util.HashMap;
import java.util.Map;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.planner.hint.FlinkHints;
import org.apache.flink.table.planner.plan.nodes.calcite.Sink;

/** The table options accepted by the stock sink factory, including statement overrides. */
public final class SinkTableOptions {
  private SinkTableOptions() {}

  public static Map<String, String> of(Sink sink) {
    var context = sink.contextResolvedTable();
    if (context == null || !(context.getResolvedTable() instanceof ResolvedCatalogTable))
      return null;
    Map<String, String> options = new HashMap<>(context.getResolvedTable().getOptions());
    options.putAll(FlinkHints.getHintedOptions(sink.hints()));
    return options;
  }
}
