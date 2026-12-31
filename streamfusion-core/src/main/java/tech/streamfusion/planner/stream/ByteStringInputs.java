package tech.streamfusion.planner.stream;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.function.Consumer;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;
import tech.streamfusion.operator.NativeUdf;
import tech.streamfusion.planner.ByteStringSink;
import tech.streamfusion.planner.ColumnarInput;
import tech.streamfusion.planner.HostStringInputs;
import tech.streamfusion.planner.common.CertifiedOp;
import tech.streamfusion.planner.common.ExpressionKind;
import tech.streamfusion.planner.common.ScalarOp;

/** Tracks which logical STRING columns use Arrow Binary through byte-compatible operators. */
final class ByteStringInputs {
  private ByteStringInputs() {}

  static RelNode prepare(
      RelNode root, boolean finalOutput, boolean hasBuiltin, Consumer<RelNode> rejection) {
    // Keep the existing final-Calc route, including when its row producer guarantees UTF-8.
    RelNode direct = prepareFinalCalc(root, finalOutput);
    if (!hasBuiltin && !hasUnverifiedIngress(direct)) return direct;
    Prepared prepared = prepareTree(root, finalOutput, finalOutput, Ingress.ORDINARY, rejection);
    if (prepared == null) return null;
    if (!finalOutput && !prepared.byteStrings.isEmpty()) {
      rejection.accept(root);
      return null;
    }
    return prepared.node;
  }

  private static RelNode prepareFinalCalc(RelNode root, boolean finalOutput) {
    if (root instanceof StreamPhysicalSink && !(root instanceof ColumnarInput)
        || root instanceof StreamPhysicalArrowToRowData && finalOutput) {
      RelNode input = prepareFinalCalc(root.getInput(0), true);
      return input == root.getInput(0) ? root : root.copy(root.getTraitSet(), List.of(input));
    }
    if (!finalOutput || !(root instanceof StreamPhysicalNativeCalc)
        || !(root.getInput(0) instanceof StreamPhysicalRowDataToArrow)) return root;
    var calc = (StreamPhysicalNativeCalc) root;
    var input = (StreamPhysicalRowDataToArrow) calc.getInput(0);
    if (input.preservesCollections()) return root;
    BitSet columns = scalarStrings(input);
    if (columns.isEmpty()) return root;
    var used = new BitSet();
    if (calc.byteStringOutputs(columns, used) == null || used.isEmpty()) return root;
    input = input.withByteStringColumns(columns.stream().toArray());
    if (calc.hasStringPassthrough() || calc.requiresOriginalStringInputs())
      input = input.withStringCaches();
    return root.copy(root.getTraitSet(), List.of(input));
  }

  private static final class Prepared {
    final RelNode node;
    final BitSet byteStrings;
    final boolean representedStrings;

    Prepared(RelNode node, BitSet byteStrings) {
      this(node, byteStrings, false);
    }

    Prepared(RelNode node, BitSet byteStrings, boolean representedStrings) {
      this.node = node;
      this.byteStrings = byteStrings;
      this.representedStrings = representedStrings;
    }
  }

  private enum Ingress {
    ORDINARY,
    KEY_EXCHANGE,
    JSON_EXTREMA_EXCHANGE,
    JSON_EXTREMA_ROWS,
    JSON_SERIALIZED_EXCHANGE,
    JSON_SERIALIZED_ROWS,
    SERIALIZED_EXCHANGE,
    SERIALIZED_ROWS
  }

  private static Prepared prepareTree(
      RelNode node,
      boolean preserveOutputCaches,
      boolean exitsToRows,
      Ingress ingress,
      Consumer<RelNode> rejection) {
    if (node instanceof StreamPhysicalRowDataToArrow) {
      var transpose = (StreamPhysicalRowDataToArrow) node;
      if (!transpose.needsUtf8Input() || HostStringInputs.guaranteesUtf8(transpose.getInput()))
        return new Prepared(node, new BitSet());
      if ((ingress == Ingress.JSON_EXTREMA_EXCHANGE || ingress == Ingress.JSON_EXTREMA_ROWS)
          && HostStringInputs.isFilesystemJson(transpose.getInput())
          && stringColumns(transpose).equals(scalarStrings(transpose))) {
        var verified = transpose.withVerifiedJsonText();
        if (ingress == Ingress.JSON_EXTREMA_EXCHANGE) verified = verified.withStringCaches();
        return new Prepared(verified, new BitSet());
      }
      if (ingress == Ingress.JSON_SERIALIZED_ROWS
          && HostStringInputs.isFilesystemJson(transpose.getInput())
          && stringColumns(transpose).equals(scalarStrings(transpose))) {
        return new Prepared(transpose.withVerifiedJsonText(), new BitSet());
      }
      BitSet columns = stringColumns(transpose);
      if (columns.isEmpty()) return decline(node, rejection);
      if (!columns.equals(scalarStrings(transpose))) {
        transpose = transpose.withCollectionRepresentation();
      } else if (ingress == Ingress.SERIALIZED_ROWS) {
        transpose = transpose.withCollectionRepresentation(false);
      }
      transpose = transpose.withByteStringColumns(columns.stream().toArray());
      if (preserveOutputCaches && !transpose.preservesCollections()) {
        transpose = transpose.withStringCaches();
      }
      return new Prepared(transpose, columns, transpose.preservesCollections());
    }

    boolean builtin = node instanceof StreamPhysicalNativeTableFunction
        && ((StreamPhysicalNativeTableFunction) node).usesInternalStrings();
    boolean union = node instanceof StreamPhysicalNativeUnion;
    boolean group = node instanceof StreamPhysicalNativeColumnarGroupAggregate;
    boolean window = node instanceof StreamPhysicalNativeColumnarWindowAggregate;
    boolean topN = node instanceof StreamPhysicalNativeColumnarTopN;
    boolean join = node instanceof StreamPhysicalNativeColumnarUpdatingJoin;
    var sideStrings = join ? new BitSet[node.getInputs().size()] : null;
    boolean exchange = (ingress == Ingress.KEY_EXCHANGE || ingress == Ingress.SERIALIZED_EXCHANGE
        || ingress == Ingress.JSON_SERIALIZED_EXCHANGE)
        && node instanceof StreamPhysicalNativeColumnarExchange;
    boolean forwardsSchema =
        union || exchange || node instanceof StreamPhysicalNativeWatermarkAssigner
            || node instanceof StreamPhysicalNativeMiniBatchAssigner
            || node instanceof StreamPhysicalNativeDropUpdateBefore;
    Ingress upstream = Ingress.ORDINARY;
    if (group && ((StreamPhysicalNativeColumnarGroupAggregate) node).usesSerializedTextValues()) {
      upstream = Ingress.JSON_SERIALIZED_EXCHANGE;
    } else if (topN && ingress == Ingress.JSON_SERIALIZED_ROWS) {
      upstream = Ingress.JSON_SERIALIZED_EXCHANGE;
    } else if (join || topN) {
      upstream = Ingress.SERIALIZED_EXCHANGE;
    } else if (group && ((StreamPhysicalNativeColumnarGroupAggregate) node).usesJsonTextExtrema()) {
      upstream = Ingress.JSON_EXTREMA_EXCHANGE;
    } else if (group || window) {
      upstream = Ingress.KEY_EXCHANGE;
    } else if (ingress == Ingress.JSON_EXTREMA_EXCHANGE
        && node instanceof StreamPhysicalNativeColumnarExchange) {
      upstream = Ingress.JSON_EXTREMA_ROWS;
    } else if (ingress == Ingress.JSON_SERIALIZED_EXCHANGE && exchange
        || ingress == Ingress.JSON_SERIALIZED_ROWS && (forwardsSchema
            || node instanceof StreamPhysicalNativeCalc
                && ((StreamPhysicalNativeCalc) node).projectsInputFields())) {
      upstream = Ingress.JSON_SERIALIZED_ROWS;
    } else if (ingress == Ingress.SERIALIZED_EXCHANGE && exchange
        || ingress == Ingress.SERIALIZED_ROWS && (forwardsSchema
            || node instanceof StreamPhysicalNativeCalc
                && ((StreamPhysicalNativeCalc) node).projectsInputFields())) {
      upstream = Ingress.SERIALIZED_ROWS;
    }
    boolean preserveInputCaches =
        builtin || node instanceof StreamPhysicalArrowToRowData
            || (forwardsSchema && preserveOutputCaches)
            || node instanceof StreamPhysicalNativeCalc
                && (((StreamPhysicalNativeCalc) node).requiresOriginalStringInputs()
                    || preserveOutputCaches && ((StreamPhysicalNativeCalc) node).hasStringPassthrough())
            || node instanceof StreamPhysicalNativeFilter && preserveOutputCaches
                && ((StreamPhysicalNativeFilter) node).hasStringPassthrough();
    List<RelNode> inputs = new ArrayList<>(node.getInputs().size());
    boolean changed = false;
    BitSet output = null;
    boolean represented = false;
    boolean inputExitsToRows = node instanceof StreamPhysicalArrowToRowData;
    for (RelNode input : node.getInputs()) {
      Prepared prepared =
          prepareTree(
              input,
              preserveInputCaches,
              inputExitsToRows,
              upstream,
              rejection);
      if (prepared == null) return null;
      inputs.add(prepared.node);
      changed |= prepared.node != input;
      if (join) {
        if (prepared.representedStrings) return decline(node, rejection);
        sideStrings[inputs.size() - 1] = prepared.byteStrings;
        continue;
      }
      if (union) {
        // Downstream operators may compile against the first batch's physical column types.
        if (prepared.representedStrings || output != null && !output.equals(prepared.byteStrings))
          return decline(node, rejection);
        // A stock union can serialize its inputs and clear Java caches. Only admit surviving
        // byte results here when their producing Calc created them without a cache.
        if (preserveOutputCaches
            && !prepared.byteStrings.isEmpty()
            && (!(input instanceof StreamPhysicalNativeCalc)
                || ((StreamPhysicalNativeCalc) input).hasStringPassthrough())) {
          return decline(node, rejection);
        }
        output = prepared.byteStrings;
        continue;
      }
      if (builtin) {
        if (prepared.representedStrings) return decline(node, rejection);
        output = scalarStrings(node);
        continue;
      }
      if (prepared.byteStrings.isEmpty() || node instanceof StreamPhysicalArrowToRowData) continue;
      if (node instanceof StreamPhysicalNativeCalc) {
        var calc = (StreamPhysicalNativeCalc) node;
        output = calc.representedPassthrough(prepared.byteStrings);
        if (output == null && !prepared.representedStrings)
          output = calc.byteStringOutputs(prepared.byteStrings, new BitSet());
        represented = prepared.representedStrings;
        if (output == null) {
          // The generated evaluator must see the original bytes and any original Java cache.
          Prepared originalText = preserveInputCaches ? prepared
              : prepareTree(input, true, inputExitsToRows, upstream, rejection);
          if (originalText == null) return null;
          output = new BitSet();
          var adaptive = calc.withAdaptiveText(originalText.node, originalText.byteStrings,
              originalText.representedStrings, output, exitsToRows);
          return adaptive == null ? decline(node, rejection) : new Prepared(adaptive, output);
        }
      } else if (node instanceof StreamPhysicalNativeFilter) {
        var filter = (StreamPhysicalNativeFilter) node;
        output = prepared.representedStrings
            ? filter.representedPassthrough(prepared.byteStrings)
            : filter.byteStringOutputs(prepared.byteStrings);
        represented = prepared.representedStrings;
        if (output == null) {
          Prepared originalText = preserveInputCaches ? prepared
              : prepareTree(input, true, inputExitsToRows, upstream, rejection);
          if (originalText == null) return null;
          output = new BitSet();
          var adaptive = filter.withAdaptiveText(originalText.node, originalText.byteStrings,
              originalText.representedStrings, output, exitsToRows);
          return adaptive == null ? decline(node, rejection) : new Prepared(adaptive, output);
        }
      } else if (group) {
        if (prepared.representedStrings) return decline(node, rejection);
        output =
            ((StreamPhysicalNativeColumnarGroupAggregate) node).byteKeyOutputs(prepared.byteStrings);
        if (output == null) return decline(node, rejection);
      } else if (window) {
        if (prepared.representedStrings) return decline(node, rejection);
        var aggregate = (StreamPhysicalNativeColumnarWindowAggregate) node;
        output = aggregate.byteKeyOutputs(prepared.byteStrings);
        if (output == null) return decline(node, rejection);
        return new Prepared(aggregate.withByteStringKeys(prepared.node, output), output);
      } else if (topN) {
        var rank = (StreamPhysicalNativeColumnarTopN) node;
        if (prepared.representedStrings || !rank.supportsByteStrings())
          return decline(node, rejection);
        return new Prepared(
            rank.withBytePayload(prepared.node, prepared.byteStrings), prepared.byteStrings);
      } else if (forwardsSchema) {
        if (exchange && prepared.representedStrings) return decline(node, rejection);
        output = prepared.byteStrings;
        represented = prepared.representedStrings;
      } else if (node instanceof ByteStringSink
          && ((ByteStringSink) node).supportsByteStrings(prepared.representedStrings)) {
        output = new BitSet();
      } else {
        return decline(node, rejection);
      }
    }
    if (join && (!sideStrings[0].isEmpty() || !sideStrings[1].isEmpty())) {
      var updating = (StreamPhysicalNativeColumnarUpdatingJoin) node;
      if (!updating.supportsByteStrings()) return decline(node, rejection);
      BitSet joined = (BitSet) sideStrings[0].clone();
      int leftWidth = inputs.get(0).getRowType().getFieldCount();
      if (node.getRowType().getFieldCount() > leftWidth)
        sideStrings[1].stream().forEach(column -> joined.set(leftWidth + column));
      return new Prepared(updating.withBytePayload(inputs, sideStrings[0], sideStrings[1]), joined);
    }
    BitSet byteStrings = output == null ? new BitSet() : output;
    return new Prepared(changed ? node.copy(node.getTraitSet(), inputs) : node, byteStrings,
        represented);
  }

  private static Prepared decline(RelNode node, Consumer<RelNode> rejection) {
    rejection.accept(node);
    return null;
  }

  static boolean hasUnverifiedIngress(RelNode root) {
    if (root instanceof StreamPhysicalRowDataToArrow) {
      return ((StreamPhysicalRowDataToArrow) root).needsUtf8Input()
          && !HostStringInputs.guaranteesUtf8(root.getInput(0));
    }
    return root.getInputs().stream().anyMatch(ByteStringInputs::hasUnverifiedIngress);
  }

  private static BitSet stringColumns(RelNode input) {
    var columns = new BitSet();
    var fields = input.getRowType().getFieldList();
    for (int i = 0; i < fields.size(); i++) {
      if (tech.streamfusion.planner.JsonStringIdentity.containsCharacter(fields.get(i).getType())) {
        columns.set(i);
      }
    }
    return columns;
  }

  static boolean readsRepresentedInput(
      int root, int[] kinds, int[] payload, int[] children, BitSet represented) {
    int pending = 1;
    for (int node = root; pending > 0; node++) {
      if (kinds[node] == ExpressionKind.INPUT_REF.code() && represented.get(payload[node])) {
        return true;
      }
      pending += children[node] - 1;
    }
    return false;
  }

  private static BitSet scalarStrings(RelNode input) {
    var columns = new BitSet();
    var fields = input.getRowType().getFieldList();
    for (int i = 0; i < fields.size(); i++) {
      var type = fields.get(i).getType();
      // Nested values have a separate representation contract.
      if (type.isStruct() || type.getComponentType() != null || type.getKeyType() != null)
        return new BitSet();
      if (SqlTypeFamily.CHARACTER.contains(type)) columns.set(i);
    }
    return columns;
  }

  static BitSet groupingKeyOutputs(BitSet input, int[] keyColumns) {
    var remaining = (BitSet) input.clone();
    var output = new BitSet();
    for (int i = 0; i < keyColumns.length; i++) {
      int column = keyColumns[i];
      if (input.get(column)) {
        output.set(i);
        remaining.clear(column);
      }
    }
    return remaining.isEmpty() ? output : null;
  }

  static BitSet outputs(
      int[] kinds,
      int[] payload,
      int[] children,
      long[] parameters,
      int[] projections,
      int condition,
      BitSet input,
      RelDataType output,
      BitSet used) {
    var byteStrings = new BitSet();
    for (int i = 0; i < projections.length; i++) {
      Expression expression = visit(projections[i], kinds, payload, children, parameters, input, used);
      if (expression == null) return null;
      if (expression.byteString) {
        if (!SqlTypeFamily.CHARACTER.contains(output.getFieldList().get(i).getType())) return null;
        byteStrings.set(i);
      }
    }
    if (condition >= 0
        && !supportsPredicate(condition, kinds, payload, children, parameters, input, used))
      return null;
    return byteStrings;
  }

  static boolean supportsPredicate(
      int condition, int[] kinds, int[] payload, int[] children, long[] parameters,
      BitSet input, BitSet used) {
    Expression predicate = visit(condition, kinds, payload, children, parameters, input, used);
    return predicate != null && !predicate.byteString;
  }

  static BitSet utf8Inputs(
      int[] kinds, int[] payload, int[] children, int[] projections, int condition, BitSet input) {
    var needed = new BitSet();
    var bytes = new BitSet();
    for (int root : projections) {
      markUtf8Inputs(root, kinds, payload, children, input, needed, bytes);
      bytes.clear();
    }
    if (condition >= 0) markUtf8Inputs(condition, kinds, payload, children, input, needed, bytes);
    return needed;
  }

  private static int markUtf8Inputs(
      int node, int[] kinds, int[] payload, int[] children,
      BitSet input, BitSet needed, BitSet resultBytes) {
    ExpressionKind kind = ExpressionKind.fromCode(kinds[node]);
    if (kind == ExpressionKind.INPUT_REF) {
      if (input.get(payload[node])) resultBytes.set(payload[node]);
      return node + 1;
    }
    int next = node + 1;
    if (children[node] == 0) return next;
    var arguments = new BitSet();
    for (int i = 0; i < children[node]; i++) {
      next = markUtf8Inputs(next, kinds, payload, children, input, needed,
          kind == ExpressionKind.STRING_TRIM && i == 0 ? new BitSet() : arguments);
    }
    int operation = kind == ExpressionKind.CALL || kind == ExpressionKind.REPRESENTED_STRING_EDIT
        || kind == ExpressionKind.SERIALIZED_STRING_EDIT ? payload[node] : -1;
    if (kind == ExpressionKind.STRING_TRIM || returnsByteString(operation)) {
      resultBytes.or(arguments);
    } else if (!acceptsByteStringInput(kind, operation)) {
      needed.or(arguments);
    }
    return next;
  }

  private static final class Expression {
    final int next;
    final boolean byteString;

    Expression(int next, boolean byteString) {
      this.next = next;
      this.byteString = byteString;
    }
  }

  private static Expression visit(
      int node, int[] kinds, int[] payload, int[] children, long[] parameters, BitSet input,
      BitSet used) {
    ExpressionKind kind = ExpressionKind.fromCode(kinds[node]);
    if (kind == ExpressionKind.INPUT_REF) {
      boolean bytes = input.get(payload[node]);
      if (bytes) used.set(payload[node]);
      return new Expression(node + 1, bytes);
    }
    boolean byteTrim = kind == ExpressionKind.CERTIFIED_BUILTIN
        && parameters[payload[node] + 1] == NativeUdf.TYPE_BINARY
        && parameters[payload[node] + 2] >= CertifiedOp.TRIM
        && parameters[payload[node] + 2] <= CertifiedOp.RTRIM;
    switch (kind) {
      case CERTIFIED_BUILTIN:
        if (!byteTrim) return null;
        break;
      case LIT_LONG:
      case LIT_DOUBLE:
      case LIT_STRING:
      case LIT_BOOL:
      case LIT_NULL:
      case LIT_INT:
      case LIT_SMALL:
      case LIT_TINY:
      case LIT_INTERVAL:
      case LIT_DECIMAL:
      case LIT_FLOAT:
      case LIT_BINARY:
      case LIT_TEMPORAL:
      case LIT_TIMESTAMP:
      case LIT_TYPED_NULL:
      case STRING_COMPARISON:
      case STRING_FUSION:
      case REPRESENTED_STRING_CASE:
      case REPRESENTED_STRING_EDIT:
      case SERIALIZED_STRING_EDIT:
      case REPRESENTED_STRING_LENGTH:
      case REPRESENTED_STRING_COMPARISON:
      case STRING_TRIM:
      case CALL:
      case CAST:
      case BINARY_CAST:
      case CAST_NARROW:
      case CAST_DECIMAL:
      case PARSED_DECIMAL:
      case TEXT_FLOAT:
      case FLOAT_TO_STRING:
      case FLOATING_ROUND:
      case DECIMAL_DIVIDE:
      case DECIMAL_MOD:
      case DECIMAL_ADD:
      case DECIMAL_SUBTRACT:
      case DECIMAL_MULTIPLY:
      case DECIMAL_ROUND:
      case DECIMAL_TRUNCATE:
      case DECIMAL_FLOAT:
      case INTEGER_TO_STRING:
      case RANDOM:
        break;
      default:
        return null;
    }
    int operation = kind == ExpressionKind.CALL || kind == ExpressionKind.REPRESENTED_STRING_EDIT
        || kind == ExpressionKind.SERIALIZED_STRING_EDIT ? payload[node] : -1;
    int next = node + 1;
    boolean hasByteInput = false;
    boolean byteTrimSource = false;
    for (int i = 0; i < children[node]; i++) {
      Expression child = visit(next, kinds, payload, children, parameters, input, used);
      if (child == null) return null;
      if (child.byteString
          && !byteTrim
          && !acceptsByteStringInput(kind, operation)) return null;
      hasByteInput |= child.byteString;
      if (kind == ExpressionKind.STRING_TRIM && i == 1) byteTrimSource = child.byteString;
      next = child.next;
    }
    boolean byteResult =
        byteTrim || byteTrimSource || operation == ScalarOp.FROM_BASE64
            || operation == ScalarOp.BYTE_STRING_CASE
            || hasByteInput && returnsByteString(operation);
    return new Expression(next, byteResult);
  }

  private static boolean acceptsByteStringInput(ExpressionKind kind, int operation) {
    switch (kind) {
      case REPRESENTED_STRING_EDIT:
      case SERIALIZED_STRING_EDIT:
        return operation != ScalarOp.CHARACTER_CAST_WIDTH;
      case STRING_COMPARISON:
      case STRING_FUSION:
      case REPRESENTED_STRING_CASE:
      case REPRESENTED_STRING_LENGTH:
      case REPRESENTED_STRING_COMPARISON:
      case STRING_TRIM:
      case BINARY_CAST:
      case PARSED_DECIMAL:
        return true;
      default:
        return acceptsByteStringInput(operation);
    }
  }

  private static boolean acceptsByteStringInput(int operation) {
    switch (operation) {
      case ScalarOp.IS_NULL:
      case ScalarOp.IS_NOT_NULL:
      case ScalarOp.BYTE_STRING_CASE:
      case ScalarOp.ASCII:
      case ScalarOp.CHAR_LENGTH:
      case ScalarOp.POSITION:
      case ScalarOp.CONCAT:
      case ScalarOp.CONCAT_WS:
      case ScalarOp.TRIM_WHITESPACE:
      case ScalarOp.LTRIM_WHITESPACE:
      case ScalarOp.RTRIM_WHITESPACE:
      case ScalarOp.MD5:
      case ScalarOp.SHA1:
      case ScalarOp.SHA224:
      case ScalarOp.SHA256:
      case ScalarOp.SHA384:
      case ScalarOp.SHA512:
      case ScalarOp.TO_BASE64:
      case ScalarOp.TO_BASE64_BINARY:
      case ScalarOp.FROM_BASE64:
        return true;
      default:
        return false;
    }
  }

  private static boolean returnsByteString(int operation) {
    return operation == ScalarOp.BYTE_STRING_CASE || operation == ScalarOp.CONCAT || operation == ScalarOp.CONCAT_WS
        || operation == ScalarOp.TRIM_WHITESPACE || operation == ScalarOp.LTRIM_WHITESPACE
        || operation == ScalarOp.RTRIM_WHITESPACE;
  }
}
