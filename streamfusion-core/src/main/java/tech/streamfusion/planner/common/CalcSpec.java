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

  private CalcSpec(
      RowType outputType,
      EncodedExpression expression,
      int[] byteInputs,
      boolean preserveStringCaches) {
    this.outputType = outputType;
    this.expression = PreparedExpression.copyOf(expression);
    this.byteInputs = byteInputs.clone();
    this.preserveStringCaches = preserveStringCaches;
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
    String mismatch = CalcOutputTypeCheck.mismatch(expression, input, output, retained, byteInputs);
    return mismatch == null
        ? Admission.accepted(new CalcSpec(output, expression, byteInputs, preserveStringCaches))
        : Admission.declined(mismatch);
  }

  public int[] byteInputs() {
    return byteInputs.clone();
  }

  public boolean preservesStringCaches() {
    return preserveStringCaches;
  }

  public RowType outputType() { return outputType; }

  public PreparedExpression expression() { return expression; }
}
