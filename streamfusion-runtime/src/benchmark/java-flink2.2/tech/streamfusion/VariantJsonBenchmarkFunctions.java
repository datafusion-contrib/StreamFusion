package tech.streamfusion;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.variant.BinaryVariantInternalBuilder;

/** Stock Flink 2.2 JSON-to-VARIANT control over prepared RowData. */
public final class VariantJsonBenchmarkFunctions {
  private static RowData[] input;

  public static void prepare(int rows, int fields, boolean nullable, boolean cached) {
    input = new RowData[rows];
    var serializer = new RowDataSerializer(RowType.of(new VarCharType(VarCharType.MAX_LENGTH)));
    for (int row = 0; row < rows; row++) {
      StringBuilder json = new StringBuilder("{");
      for (int field = 0; field < fields; field++) {
        if (field > 0) json.append(',');
        json.append("\"f")
            .append(field)
            .append("\":[")
            .append((row + field) % 127)
            .append(",\"漢😀\",true]");
      }
      json.append('}');
      String text = json.toString();
      StringData value =
          nullable && row % 7 == 0
              ? null
              : cached
                  ? StringData.fromString(text)
                  : StringData.fromBytes(text.getBytes(java.nio.charset.StandardCharsets.UTF_8));
      var rowData = GenericRowData.of(value);
      input[row] = cached ? rowData : serializer.toBinaryRow(rowData).copy();
    }
  }

  public static double[] measure(int loops) throws Exception {
    long checksum = 0;
    long start = System.nanoTime();
    for (int loop = 0; loop < loops; loop++) {
      for (RowData row : input) {
        if (row.isNullAt(0)) {
          checksum--;
        } else {
          var result = BinaryVariantInternalBuilder.parseJson(row.getString(0).toString(), false);
          checksum += consume(result.getValue()) + consume(result.getMetadata());
        }
      }
    }
    return new double[] {System.nanoTime() - start, checksum};
  }

  private static int consume(byte[] bytes) {
    return bytes.length
        + Byte.toUnsignedInt(bytes[0])
        + Byte.toUnsignedInt(bytes[bytes.length - 1]);
  }

  private VariantJsonBenchmarkFunctions() {}
}
