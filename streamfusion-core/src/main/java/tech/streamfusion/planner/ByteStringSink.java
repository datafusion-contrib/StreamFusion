package tech.streamfusion.planner;

/** Terminal columnar sink with a verified writer contract for Binary-backed logical STRINGs. */
public interface ByteStringSink extends ColumnarInput {
  boolean supportsByteStrings(boolean representedStrings);
}
