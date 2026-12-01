package tech.streamfusion.planner.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamMap;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.batch.BatchExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.compat.FlinkTestSources;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.planner.ArrowToRowDataExecNode;
import tech.streamfusion.planner.RowDataToArrowExecNode;
import tech.streamfusion.planner.common.CommonArrowToRowDataExecNode;
import tech.streamfusion.planner.common.CommonRowDataToArrowExecNode;
import tech.streamfusion.planner.common.CommonShareExecNode;
import tech.streamfusion.planner.common.CommonUnionExecNode;

class StatelessExecModeTest {
  private final Configuration config = new Configuration();
  private final RowType row = RowType.of(new IntType());

  @Test
  void batchDelegatesHaveNoStreamingModeAndKeepTheirWireType() {
    for (ExecNode<?> common :
        List.of(
            new CommonRowDataToArrowExecNode(
                config, InputProperty.DEFAULT, row, "entry", false, null),
            new CommonArrowToRowDataExecNode(config, InputProperty.DEFAULT, row, "exit"),
            new CommonShareExecNode(config, InputProperty.DEFAULT, row, "share", 2),
            new CommonUnionExecNode(
                config,
                List.of(InputProperty.DEFAULT, InputProperty.DEFAULT),
                row,
                "union",
                true))) {
      assertFalse(common instanceof StreamExecNode, common.getClass().getName());
      assertFalse(common instanceof BatchExecNode, common.getClass().getName());
      var batch = new BatchNativeExecNode<>(config, common);
      assertTrue(batch instanceof BatchExecNode);
      assertFalse(StreamExecNode.class.isInstance(batch));
      assertEquals(!(common instanceof CommonArrowToRowDataExecNode), batch.outputsArrow());
      assertEquals(common.getInputProperties(), batch.getInputProperties());
      assertEquals(common.getOutputType(), batch.getOutputType());
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void sourceLoweringTranslatesStockInputOnlyWhenNeeded(boolean requiresStock, boolean declines)
      throws IOException {
    var tables = (TableEnvironmentImpl) NativePlannerTestEnvironment.createBatch(config);
    var planner = (PlannerBase) tables.getPlanner();
    var stock =
        FlinkTestSources.fromData(
                planner.getExecEnv(), InternalTypeInfo.of(row), GenericRowData.of(1))
            .getTransformation();
    var nativeInput =
        new OneInputTransformation<>(
            stock,
            "connector Arrow output",
            SimpleOperatorFactory.of(new StreamMap<RowData, ArrowBatch>(value -> null)),
            ArrowBatchTypeInformation.INSTANCE,
            1);
    var translations = new AtomicInteger();
    var host =
        new ExecNodeBase<RowData>(
            ExecNodeContext.newNodeId(), new ExecNodeContext("batch-exec-test-scan_1"),
            config, List.of(), row, "host scan") {
          @Override
          protected Transformation<RowData> translateToPlanInternal(
              PlannerBase planner, ExecNodeConfig config) {
            translations.incrementAndGet();
            return stock;
          }
        };
    var boundary =
        new CommonRowDataToArrowExecNode(config, InputProperty.DEFAULT, row, "entry", false, null);
    boundary.setInputEdges(List.of(ExecEdge.builder().source(host).target(boundary).build()));
    boundary.allowNativeFileSource(new CommonRowDataToArrowExecNode.SourceConversion() {
      @Override
      public boolean requiresStockInput() {
        return requiresStock;
      }

      @Override
      public Transformation<ArrowBatch> translate(
          PlannerBase planner, Transformation<RowData> input, RowType output, int rows) {
        if (requiresStock) assertSame(stock, input);
        else assertNull(input);
        return declines ? null : nativeInput;
      }
    });

    var result = boundary.translateToPlan(planner);
    assertEquals(requiresStock || declines ? 1 : 0, translations.get());
    if (declines) {
      assertSame(ArrowBatchTypeInformation.INSTANCE, result.getOutputType());
      assertTrue(result.getTransitivePredecessors().contains(stock));
    } else {
      assertSame(nativeInput, result);
    }
  }

  @Test
  void publicStreamingEntriesKeepTheirModeAndFluentReturnTypes() {
    var entry =
        new RowDataToArrowExecNode(config, InputProperty.DEFAULT, row, "entry", false, null);
    assertTrue(entry instanceof StreamExecNode);
    assertFalse(entry instanceof BatchExecNode);
    assertEquals(entry, entry.withBinaryRowKeys());
    assertEquals(entry, entry.withByteStringColumns(new int[0]));
    assertFalse(entry.acceptsNativeFileSource());
    assertTrue(
        new ArrowToRowDataExecNode(config, InputProperty.DEFAULT, row, "exit")
            instanceof StreamExecNode);
  }
}
