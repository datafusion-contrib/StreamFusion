package tech.streamfusion.planner.stream;

import java.time.Duration;
import java.util.Map;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.abilities.source.SourceAbilitySpec;
import org.apache.flink.table.planner.plan.abilities.source.SourceWatermarkSpec;
import org.apache.flink.table.planner.plan.abilities.source.WatermarkPushDownSpec;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalTableSourceScan;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.flink.util.TimeUtils;
import tech.streamfusion.operator.WatermarkExpression;

/**
 * A scan's pushed-down source watermark, in the shapes the native sources reproduce: bounded
 * out-of-orderness ({@code rt} or {@code rt - INTERVAL const}, with a day-time or year-month
 * interval) where the rowtime read from the scan is either a physical timestamp column or {@code
 * TO_TIMESTAMP_LTZ(bigintCol, 3)} (a computed rowtime over epoch millis — the common Kafka-table
 * idiom), periodic emit, no alignment. Flink pushes the table's {@code WATERMARK} clause into a
 * scan whose connector supports watermark push-down (as Kafka does), so no separate assigner node
 * exists in the plan — whichever operator replaces the scan must regenerate the watermarks or the
 * query never fires its event-time timers. {@link #UNSUPPORTED} marks a watermarked scan outside
 * the reproducible shapes; the caller must then leave the whole scan on the host.
 */
final class ScanWatermarkSpec {

  /** Watermarked, but not in a shape the native source reproduces — leave the scan on the host. */
  static final ScanWatermarkSpec UNSUPPORTED = new ScanWatermarkSpec(-1, null, null, 0, false);

  final int rowtimeIndex;
  final String rowtimeFieldName;
  final WatermarkExpression expression;
  final long idleTimeoutMillis;
  final boolean emitOnEvent;

  private ScanWatermarkSpec(
      int rowtimeIndex,
      String rowtimeFieldName,
      WatermarkExpression expression,
      long idleTimeoutMillis,
      boolean emitOnEvent) {
    this.rowtimeIndex = rowtimeIndex;
    this.rowtimeFieldName = rowtimeFieldName;
    this.expression = expression;
    this.idleTimeoutMillis = idleTimeoutMillis;
    this.emitOnEvent = emitOnEvent;
  }

  /** This spec with the rowtime column re-indexed for a projected output type. */
  ScanWatermarkSpec withRowtimeIndex(int index) {
    return new ScanWatermarkSpec(
        index, rowtimeFieldName, expression.remapInput(rowtimeIndex, index), idleTimeoutMillis,
        emitOnEvent);
  }

  /**
   * The scan's watermark: {@code null} when the table declares none, {@link #UNSUPPORTED} when it
   * declares one the native source can't reproduce, else the parsed spec.
   */
  static ScanWatermarkSpec of(StreamPhysicalTableSourceScan scan) {
    return of(scan, false);
  }

  static ScanWatermarkSpec of(StreamPhysicalTableSourceScan scan, boolean supportsEventBoundaries) {
    TableSourceTable table = scan.getTable().unwrap(TableSourceTable.class);
    if (table == null) {
      return null;
    }
    WatermarkPushDownSpec pushed = null;
    for (SourceAbilitySpec ability : table.abilitySpecs()) {
      if (ability instanceof WatermarkPushDownSpec) {
        pushed = (WatermarkPushDownSpec) ability;
      } else if (ability instanceof SourceWatermarkSpec) {
        return UNSUPPORTED; // SOURCE_WATERMARK(): the connector's own strategy, nothing to mirror
      }
    }
    if (pushed == null) {
      return null;
    }
    // The spec also names its rowtime as an expression over the scan (wrapped in a Reinterpret for a
    // computed rowtime); it must be one of the supported terms and agree with the watermark
    // expression's column.
    Integer rowtimeFromExpr = null;
    if (tech.streamfusion.compat.FlinkCompat.watermarkRowtime(pushed).isPresent()) {
      Integer index =
          rowtimeTerm(
              stripReinterpret(
                  tech.streamfusion.compat.FlinkCompat.watermarkRowtime(pushed).get()));
      if (index == null) {
        return UNSUPPORTED;
      }
      rowtimeFromExpr = index;
    }
    Map<String, String> options = FilesystemTables.options(scan);
    if (options == null) return UNSUPPORTED;
    var hint = scan.getHints().stream()
        .filter(option -> "OPTIONS".equalsIgnoreCase(option.hintName))
        .findFirst();
    if (hint.isPresent()) {
      options = new java.util.HashMap<>(options);
      options.putAll(hint.get().kvOptions);
    }
    boolean emitOnEvent = "on-event".equalsIgnoreCase(options.get("scan.watermark.emit.strategy"));
    if ((emitOnEvent && !supportsEventBoundaries)
        || options.containsKey("scan.watermark.alignment.group")) {
      return UNSUPPORTED;
    }
    RexNode term = rowtimeOperand(pushed.getWatermarkExpr());
    Integer rowtimeIndex = rowtimeTerm(term);
    if (rowtimeIndex == null) {
      return UNSUPPORTED;
    }
    if (rowtimeFromExpr != null && !rowtimeFromExpr.equals(rowtimeIndex)) {
      return UNSUPPORTED; // the watermark reads a different column than the declared rowtime
    }
    // Direct rowtime columns carry Flink's indicator; TO_TIMESTAMP_LTZ reads BIGINT epoch millis.
    if (rowtimeIndex >= scan.getRowType().getFieldCount()) {
      return UNSUPPORTED;
    }
    org.apache.calcite.rel.type.RelDataType fieldType =
        scan.getRowType().getFieldList().get(rowtimeIndex).getType();
    boolean valid =
        isEpochMillisTerm(term)
            ? fieldType.getSqlTypeName() == org.apache.calcite.sql.type.SqlTypeName.BIGINT
            : FlinkTypeFactory$.MODULE$.isRowtimeIndicatorType(fieldType);
    if (!valid) {
      return UNSUPPORTED;
    }
    WatermarkExpression expression =
        WatermarkExpressionPlanner.encode(
            pushed.getWatermarkExpr(), rowtimeIndex, isEpochMillisTerm(term), scan.getRowType());
    if (expression == null) {
      return UNSUPPORTED;
    }
    return new ScanWatermarkSpec(
        rowtimeIndex,
        scan.getRowType().getFieldNames().get(rowtimeIndex),
        expression,
        idleTimeoutMillis(scan, options),
        emitOnEvent);
  }

  /**
   * The effective source idle timeout: the table's {@code scan.watermark.idle-timeout} when set, else
   * the global {@code table.exec.source.idle-timeout} — the same precedence as Flink's pushed strategy.
   */
  private static long idleTimeoutMillis(
      StreamPhysicalTableSourceScan scan, Map<String, String> options) {
    String perTable = options.get("scan.watermark.idle-timeout");
    if (perTable != null) {
      return TimeUtils.parseDuration(perTable).toMillis();
    }
    Duration global =
        ShortcutUtils.unwrapTableConfig(scan)
            .get(ExecutionConfigOptions.TABLE_EXEC_SOURCE_IDLE_TIMEOUT);
    return global.toMillis();
  }

  /**
   * Locate the rowtime term; the shared expression encoder validates every operation and literal.
   */
  private static RexNode rowtimeOperand(RexNode expr) {
    while (expr instanceof RexCall) {
      RexCall call = (RexCall) expr;
      if (call.getOperator().getKind() == SqlKind.MINUS && call.getOperands().size() == 2) {
        expr = call.getOperands().get(0);
      } else {
        break;
      }
    }
    return expr;
  }

  /**
   * The rowtime read from the scan, as the index of the column it scans, or null if not a supported
   * term. Two terms are supported: a direct column reference (a physical rowtime timestamp), and
   * {@code TO_TIMESTAMP_LTZ(col, 3)} — a rowtime computed from epoch millis, whose max is the max of
   * the bigint column itself.
   */
  private static Integer rowtimeTerm(RexNode node) {
    if (node instanceof RexInputRef) {
      return ((RexInputRef) node).getIndex();
    }
    if (isEpochMillisTerm(node)) {
      return ((RexInputRef) ((RexCall) node).getOperands().get(0)).getIndex();
    }
    return null;
  }

  /** Whether this is {@code TO_TIMESTAMP_LTZ(colRef, 3)} — millisecond precision only, matching the
   * expression engine's own gate for the function. */
  private static boolean isEpochMillisTerm(RexNode node) {
    if (!(node instanceof RexCall)) {
      return false;
    }
    RexCall call = (RexCall) node;
    if (!"TO_TIMESTAMP_LTZ".equals(call.getOperator().getName())
        || call.getOperands().size() != 2
        || !(call.getOperands().get(0) instanceof RexInputRef)
        || !(call.getOperands().get(1) instanceof RexLiteral)) {
      return false;
    }
    java.math.BigDecimal precision =
        ((RexLiteral) call.getOperands().get(1)).getValueAs(java.math.BigDecimal.class);
    return precision != null && precision.compareTo(java.math.BigDecimal.valueOf(3)) == 0;
  }

  /** Unwraps the {@code Reinterpret} cast the push-down rule puts around a computed rowtime. */
  private static RexNode stripReinterpret(RexNode node) {
    if (node instanceof RexCall
        && ((RexCall) node).getOperator().getKind() == SqlKind.REINTERPRET) {
      return ((RexCall) node).getOperands().get(0);
    }
    return node;
  }
}
