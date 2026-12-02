package tech.streamfusion.operator;

/** Uses Flink's insert-row convention when a batch Calc builds new projected rows. */
public final class NativeBoundedProjectionCalcOperator extends NativeCalcOperator {
  private static final long serialVersionUID = 1L;

  public NativeBoundedProjectionCalcOperator(
      int[] kinds,
      int[] payload,
      int[] childCounts,
      long[] longs,
      double[] doubles,
      String[] strings,
      int[] projectionRoots,
      int conditionRoot,
      String[] outputNames,
      NativeUdf.Binding udfBinding) {
    super(kinds, payload, childCounts, longs, doubles, strings, projectionRoots, conditionRoot,
        outputNames, udfBinding);
  }

  @Override
  protected boolean preserveRowKinds() {
    return false;
  }
}
