package tech.streamfusion.planner.common;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.arrow.ByteStringTransport;
import tech.streamfusion.arrow.NestedRepresentation;

class TemporalIngressSchemaTest {
  private static CommonRowDataToArrowExecNode transpose() {
    var type = RowType.of(new VarCharType(100),
        RowType.of(new VarCharType(100), new BigIntType()), new TimestampType(3));
    return new CommonRowDataToArrowExecNode(
        new Configuration(), InputProperty.DEFAULT, type, "RowDataToArrow", true, null);
  }

  @Test
  void preservingRowBytesLeavesSiblingStringColumnsFlat() {
    var node = transpose().withBinaryRowKeys(new int[] {1});
    var schema = Schema.deserializeMessage(ByteBuffer.wrap(node.inputSchema()));
    assertEquals(ArrowType.Utf8.INSTANCE, schema.getFields().get(0).getType());
    assertTrue(schema.getFields().get(1).getChildren().stream()
        .anyMatch(NestedRepresentation::isBinaryRowBytes));
    assertTrue(NestedRepresentation.isString(schema.getFields().get(1).getChildren().get(0)));
    var original = Schema.deserializeMessage(ByteBuffer.wrap(transpose().inputSchema()));
    assertEquals(original.getFields().get(2), schema.getFields().get(2));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void byteStringsAndBinaryRowsComposeInEitherConfigurationOrder(boolean bytesFirst) {
    var node = transpose();
    if (bytesFirst) node.withByteStringColumns(new int[] {0, 1});
    node.withBinaryRowKeys(new int[] {1});
    if (!bytesFirst) node.withByteStringColumns(new int[] {0, 1});
    var schema = Schema.deserializeMessage(ByteBuffer.wrap(node.inputSchema()));
    assertTrue(ByteStringTransport.isString(schema.getFields().get(0)));
    var row = schema.getFields().get(1);
    assertTrue(row.getChildren().stream().anyMatch(NestedRepresentation::isBinaryRowBytes));
    assertTrue(ByteStringTransport.isString(row.getChildren().get(0).getChildren().get(0)));
  }
}
