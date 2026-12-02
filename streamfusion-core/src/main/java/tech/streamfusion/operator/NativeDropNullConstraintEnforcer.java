package tech.streamfusion.operator;

/** Applies Flink's NOT NULL DROP policy to Arrow batches. */
public final class NativeDropNullConstraintEnforcer extends NativeConstraintEnforcer {
  private static final long serialVersionUID = 1L;

  public NativeDropNullConstraintEnforcer(String[] fieldNames) {
    super(fieldNames);
  }

  @Override
  protected boolean dropsNullRows() {
    return true;
  }
}
