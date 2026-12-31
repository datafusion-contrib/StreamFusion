package tech.streamfusion.planner.batch;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.apache.calcite.rel.RelNode;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.streaming.api.operators.OutputFormatOperatorFactory;
import org.apache.flink.streaming.api.transformations.LegacySinkTransformation;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.delegation.PlannerFactory;
import org.apache.flink.table.planner.delegation.BatchPlanner;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeGraph;
import org.apache.flink.table.planner.plan.optimize.BatchCommonSubGraphBasedOptimizer;
import org.apache.flink.table.planner.plan.optimize.Optimizer;
import org.apache.flink.table.planner.utils.JavaScalaConversionUtil;
import scala.collection.Seq;
import tech.streamfusion.planner.NativeConfig;
import tech.streamfusion.planner.NativePlanner;

/** Retains Flink's batch planning and substitutes native computation over expanded sink roots. */
public final class NativeBatchPlanner extends BatchPlanner {
  private final BatchPlanScan scan;
  private boolean compilingPlan;

  public NativeBatchPlanner(PlannerFactory.Context context) {
    super(
        context.getExecutor(),
        context.getTableConfig(),
        context.getModuleManager(),
        context.getFunctionCatalog(),
        context.getCatalogManager(),
        context.getClassLoader());
    scan = NativePlanner.installBatch(context.getTableConfig());
    scan.deferToCompletePlan();
    scan.allowNativeJoinTasks();
  }

  @Override
  public Seq<org.apache.flink.table.planner.plan.nodes.exec.processor.ExecNodeGraphProcessor>
      getExecNodeGraphProcessors() {
    var processors = JavaScalaConversionUtil.toJava(super.getExecNodeGraphProcessors());
    var result =
        new java.util.ArrayList<
            org.apache.flink.table.planner.plan.nodes.exec.processor.ExecNodeGraphProcessor>();
    for (var processor : processors) {
      result.add(
          (graph, context) -> {
            boolean arrowTasks = hasNativeTasks(graph);
            // Host multiple-input fusion hardcodes RowData serializers and cannot contain Arrow
            // tasks.
            if (arrowTasks
                && processor
                    instanceof
                    org.apache.flink.table.planner.plan.nodes.exec.processor
                        .MultipleInputNodeCreationProcessor) return graph;
            var processed = processor.process(graph, context);
            return arrowTasks
                ? BatchArrowGraphBoundaries.preserve(processed, getTableConfig())
                : processed;
          });
    }
    result.add((graph, context) -> BatchArrowSourceConversion.prepare(graph, getTableConfig()));
    return JavaScalaConversionUtil.toScala(result);
  }

  private static boolean hasNativeTasks(
      org.apache.flink.table.planner.plan.nodes.exec.ExecNodeGraph graph) {
    var pending =
        new java.util.ArrayDeque<org.apache.flink.table.planner.plan.nodes.exec.ExecNode<?>>(
            graph.getRootNodes());
    var visited =
        java.util.Collections.newSetFromMap(
            new java.util.IdentityHashMap<
                org.apache.flink.table.planner.plan.nodes.exec.ExecNode<?>, Boolean>());
    while (!pending.isEmpty()) {
      var node = pending.removeFirst();
      if (!visited.add(node)) continue;
      if (node instanceof BatchColumnarExecNode) return true;
      for (var edge : node.getInputEdges()) pending.add(edge.getSource());
    }
    return false;
  }

  @Override
  public List<Transformation<?>> translateToPlan(ExecNodeGraph graph) {
    var transformations = super.translateToPlan(graph);
    if (transformations.size() > 1 && EnvironmentInformation.getVersion().startsWith("1.18.")) {
      isolateFilesystemStaging(transformations);
    }
    return transformations;
  }

  private static void isolateFilesystemStaging(List<Transformation<?>> transformations) {
    Set<Path> stagingDirectories = new HashSet<>();
    for (var transformation : transformations) {
      if (!(transformation instanceof LegacySinkTransformation<?>)) continue;
      var factory = ((LegacySinkTransformation<?>) transformation).getOperatorFactory();
      if (!(factory instanceof OutputFormatOperatorFactory<?, ?>)) continue;
      var format = ((OutputFormatOperatorFactory<?, ?>) factory).getOutputFormat();
      if (!format.getClass().getName()
          .equals("org.apache.flink.connector.file.table.FileSystemOutputFormat")) continue;

      // Flink 1.18 allocates staging paths by millisecond, and each sink deletes its path at commit.
      try {
        var field = format.getClass().getDeclaredField("tmpPath");
        field.setAccessible(true);
        var path = (Path) field.get(format);
        if (!stagingDirectories.add(path)) {
          var isolated = new Path(path.getParent(), path.getName() + "-" + UUID.randomUUID());
          var filesystem = isolated.getFileSystem();
          if (!filesystem.mkdirs(isolated) && !filesystem.exists(isolated)) {
            throw new IOException("Cannot create filesystem sink staging directory " + isolated);
          }
          field.set(format, isolated);
        }
      } catch (ReflectiveOperationException | IOException e) {
        throw new TableException("Cannot isolate Flink filesystem sink staging directories", e);
      }
    }
  }

  @Override
  public org.apache.flink.table.delegation.InternalPlan compilePlan(
      List<org.apache.flink.table.operations.ModifyOperation> operations) {
    compilingPlan = true;
    try {
      return super.compilePlan(operations);
    } finally {
      compilingPlan = false;
    }
  }

  @Override
  public Optimizer getOptimizer() {
    return new BatchCommonSubGraphBasedOptimizer(this) {
      @Override
      public Seq<RelNode> postOptimize(Seq<RelNode> expanded) {
        List<RelNode> roots = JavaScalaConversionUtil.toJava(super.postOptimize(expanded));
        if (compilingPlan) return JavaScalaConversionUtil.toScala(roots);
        try (NativeConfig.Scope ignored =
            NativeConfig.usePlannerConfig(getTableConfig().getConfiguration())) {
          var connectors =
              new BatchConnectorPlans(getTableConfig(), getFlinkContext().getClassLoader());
          return JavaScalaConversionUtil.toScala(
              scan.optimizeRoots(roots, connectors::lower, connectors::hasNativeUtf8Source));
        }
      }
    };
  }
}
