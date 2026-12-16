package tech.streamfusion.planner.common;

import org.apache.calcite.rel.core.Calc;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.types.logical.RowType;

/** Shared, immutable Calc declaration after the native output schema has been verified. */
public final class CalcSpec {
  private final RowType outputType;
  private final PreparedExpression expression;
  private final int[] byteInputs;
  private final boolean preserveStringCaches;
  private final boolean preserveInputCollections;

  private CalcSpec(
      RowType outputType,
      EncodedExpression expression,
      int[] byteInputs,
      boolean preserveStringCaches,
      boolean preserveInputCollections) {
    this.outputType = outputType;
    this.expression = PreparedExpression.copyOf(expression);
    this.byteInputs = byteInputs.clone();
    this.preserveStringCaches = preserveStringCaches;
    this.preserveInputCollections = preserveInputCollections;
  }

  public static Admission<CalcSpec> check(Calc calc, EncodedExpression expression, boolean retained) {
    return check(calc.getInput().getRowType(),
        FlinkTypeFactory.toLogicalRowType(calc.getRowType()), expression, retained);
  }

  public static Admission<CalcSpec> check(
      RelDataType input, RowType output, EncodedExpression expression, boolean retained) {
    return check(input, output, expression, retained, new int[0], false);
  }

  public static Admission<CalcSpec> check(
      RelDataType input,
      RowType output,
      EncodedExpression expression,
      boolean retained,
      int[] byteInputs,
      boolean preserveStringCaches) {
    return check(input, output, expression, retained, byteInputs, preserveStringCaches,
        expression.requiresCollectionRepresentation());
  }

  public static Admission<CalcSpec> check(
      RelDataType input,
      RowType output,
      EncodedExpression expression,
      boolean retained,
      int[] byteInputs,
      boolean preserveStringCaches,
      boolean preserveInputCollections) {
    String mismatch =
        CalcOutputTypeCheck.mismatch(
            expression, input, output, retained, byteInputs, preserveInputCollections);
    return mismatch == null
        ? Admission.accepted(new CalcSpec(output, expression, byteInputs, preserveStringCaches,
            preserveInputCollections))
        : Admission.declined(mismatch);
  }

  public int[] byteInputs() {
    return byteInputs.clone();
  }

  public boolean preservesStringCaches() {
    return preserveStringCaches;
  }

  public boolean preservesInputCollections() {
    return preserveInputCollections;
  }

  public RowType outputType() { return outputType; }

  public PreparedExpression expression() { return expression; }
}
