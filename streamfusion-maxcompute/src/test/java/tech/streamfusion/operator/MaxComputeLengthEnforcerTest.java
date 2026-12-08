package tech.streamfusion.operator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.types.logical.BinaryType;
import org.apache.flink.table.types.logical.CharType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.Test;

class MaxComputeLengthEnforcerTest {
  @Test
  void padsFixedAndTrimsVariableArrowValuesBeforeTheFirstNull() throws Exception {
    var type =
        RowType.of(new CharType(3), new VarCharType(2), new BinaryType(4), new VarBinaryType(2));
    try (var allocator = new RootAllocator();
        var harness = new OneInputStreamOperatorTestHarness<>(new MaxComputeLengthEnforcer(type))) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      var fixedString = new VarCharVector("fixed_string", allocator);
      var variableString = new VarCharVector("variable_string", allocator);
      var fixedBinary = new VarBinaryVector("fixed_binary", allocator);
      var variableBinary = new VarBinaryVector("variable_binary", allocator);
      var root = VectorSchemaRoot.of(fixedString, variableString, fixedBinary, variableBinary);
      fixedString.setSafe(0, "华a".getBytes(StandardCharsets.UTF_8));
      variableString.setSafe(0, "字abc".getBytes(StandardCharsets.UTF_8));
      fixedBinary.setSafe(0, new byte[] {1, 2});
      variableBinary.setSafe(0, new byte[] {9, 8, 7});
      fixedString.setNull(1);
      root.setRowCount(2);

      var input = new ArrowBatch(root, 7);
      assertThrows(
          NullPointerException.class, () -> harness.processElement(new StreamRecord<>(input, 19)));
      var result = (StreamRecord<?>) harness.getOutput().remove();
      assertEquals(19, result.getTimestamp());
      var batch = (ArrowBatch) result.getValue();
      assertEquals(7, batch.keyGroup());
      try (var output = batch.root()) {
        assertEquals(1, output.getRowCount());
        assertEquals("华a ", output.getVector(0).getObject(0).toString());
        assertEquals("字a", output.getVector(1).getObject(0).toString());
        assertArrayEquals(new byte[] {1, 2, 0, 0}, (byte[]) output.getVector(2).getObject(0));
        assertArrayEquals(new byte[] {9, 8}, (byte[]) output.getVector(3).getObject(0));
      }
      assertEquals(0L, allocator.getAllocatedMemory());
    }
  }
}
