package tech.streamfusion.planner.stream;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalCorrelate;
import tech.streamfusion.planner.CollectionExpressionSemantics;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.ExpressionPlanning;
import tech.streamfusion.planner.NativeConfig;

/** Flink-generated builtin expansion for operands whose container representation is observable. */
final class GeneratedUnnestMatcher {
  private GeneratedUnnestMatcher() {}

  static boolean hasShape(StreamPhysicalCorrelate node) {
    return node.scan().getCall() instanceof RexCall
        && hasShape((RexCall) node.scan().getCall());
  }

  static boolean hasShape(RexCall call) {
    String name = call.getOperator().getName();
    return name.equals("$UNNEST_ROWS$1") || name.equals("$UNNEST_ROWS_WITH_ORDINALITY$1");
  }

  static boolean matches(StreamPhysicalCorrelate node) {
    if (!hasShape(node) || UnnestMatcher.unverifiedNullableRowOrdinality(node)) return false;
    if (!NativeConfig.collectionExpressionsEnabled() && usesCollectionExpression(node))
      return false;
    var join = UnnestMatcher.joinType(node);
    return (join == JoinRelType.INNER || join == JoinRelType.LEFT)
        && FilterCalcMatcher.convertibleRow(node.getInput().getRowType())
        && FilterCalcMatcher.convertibleRow(node.getRowType())
        && verifiedInput(node.getInput())
        && ((RexCall) node.scan().getCall())
            .getOperands().stream().noneMatch(ExpressionPlanning::containsUserFunction)
        && (!node.condition().isDefined()
            || !ExpressionPlanning.containsUserFunction(node.condition().get()));
  }

  private static boolean usesCollectionExpression(StreamPhysicalCorrelate node) {
    return ((RexCall) node.scan().getCall())
            .getOperands().stream()
                .anyMatch(ExpressionPlanning::containsGeneratedCollectionFunction)
        || node.condition().isDefined()
            && ExpressionPlanning.containsGeneratedCollectionFunction(node.condition().get());
  }

  static boolean preservedInput(RelNode node) {
    if (node instanceof StreamPhysicalNativeGeneratedUnnest
        || CollectionValueIdentity.scalarArrayProducer(node)) return true;
    if (node instanceof StreamPhysicalNativeTableFunction)
      return ((StreamPhysicalNativeTableFunction) node).preservesCollections();
    if (node instanceof StreamPhysicalNativeCalc)
      return ((StreamPhysicalNativeCalc) node).preservesCollections();
    if (node instanceof StreamPhysicalRowDataToArrow)
      return ((StreamPhysicalRowDataToArrow) node).preservesCollections();
    if (node instanceof StreamPhysicalNativeDropUpdateBefore
        || node instanceof StreamPhysicalNativeMiniBatchAssigner
        || node instanceof StreamPhysicalNativeWatermarkAssigner)
      return preservedInput(node.getInput(0));
    return false;
  }

  static boolean verifiedInput(RelNode node) {
    if (!(node instanceof ColumnarOutput)) return true;
    if (node instanceof StreamPhysicalNativeGeneratedUnnest
        || CollectionValueIdentity.scalarArrayProducer(node)) return true;
    if (node instanceof StreamPhysicalNativeTableFunction)
      return ((StreamPhysicalNativeTableFunction) node).preservesCollections();
    if (node instanceof StreamPhysicalNativeCalc)
      return ((StreamPhysicalNativeCalc) node).preservesCollections()
          || node.getRowType().getFieldList().stream()
              .noneMatch(field -> CollectionExpressionSemantics.sensitive(field.getType()));
    if (node instanceof StreamPhysicalNativeDropUpdateBefore
        || node instanceof StreamPhysicalNativeMiniBatchAssigner
        || node instanceof StreamPhysicalNativeWatermarkAssigner)
      return verifiedInput(node.getInput(0));
    return node.getRowType().getFieldList().stream()
        .noneMatch(field -> CollectionExpressionSemantics.sensitive(field.getType()));
  }

  static String unsupportedReason(StreamPhysicalCorrelate node) {
    if (!NativeConfig.collectionExpressionsEnabled() && usesCollectionExpression(node))
      return "UNNEST computed collection expressions disabled by"
          + " streamfusion.experimental.collectionExpressions";
    return "UNNEST generated boundary requires convertible types, verified collection input"
        + " representation, and builtin expressions";
  }

  static RelNode substitute(StreamPhysicalCorrelate node, PlanContext context) {
    return new StreamPhysicalNativeGeneratedUnnest(
        node.getCluster(),
        node.getTraitSet(),
        node.getInput(),
        node.getRowType(),
        (RexCall) node.scan().getCall(),
        node.condition().isDefined() ? node.condition().get() : null,
        UnnestMatcher.isLeft(node));
  }
}
