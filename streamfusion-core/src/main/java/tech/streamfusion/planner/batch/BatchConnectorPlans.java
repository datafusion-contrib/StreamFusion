package tech.streamfusion.planner.batch;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import org.apache.calcite.rel.RelNode;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalLookupJoin;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSort;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalTableSourceScan;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import tech.streamfusion.compat.FlinkLookupCompat;
import tech.streamfusion.planner.ColumnarInput;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.NativeConfig;
import tech.streamfusion.planner.NativePlannerExtension;
import tech.streamfusion.planner.NativePlannerExtensions;
import tech.streamfusion.planner.common.NativeRelDigests;
import tech.streamfusion.planner.common.SourceReusePolicy;

/** Applies optional connector boundaries independently of the batch compute island's coverage. */
final class BatchConnectorPlans {
  private final List<NativePlannerExtension> providers;
  private final ReadableConfig config;
  private final IdentityHashMap<
          BatchPhysicalTableSourceScan, Optional<NativePlannerExtension.BatchSource>>
      sources = new IdentityHashMap<>();
  private final IdentityHashMap<RelNode, RelNode> rewritten = new IdentityHashMap<>();

  BatchConnectorPlans(ReadableConfig config, ClassLoader loader) {
    this.config = config;
    providers = NativePlannerExtensions.load(loader).extensions();
  }

  /** Proves the input representation for generated string evaluation, independently of cost. */
  boolean hasNativeUtf8Source(RelNode node) {
    return node instanceof BatchPhysicalTableSourceScan
        && source((BatchPhysicalTableSourceScan) node)
            .map(NativePlannerExtension.BatchSource::guaranteesUtf8Strings)
            .orElse(false);
  }

  private Optional<NativePlannerExtension.BatchSource> source(BatchPhysicalTableSourceScan scan) {
    // String admission and connector lowering share the same validated scan contract.
    return sources.computeIfAbsent(
        scan,
        candidate -> {
          for (var provider : providers) {
            var source = provider.planBatchSource(candidate, config);
            if (source != null) return Optional.of(source);
          }
          return Optional.empty();
        });
  }

  List<RelNode> lower(List<RelNode> roots) {
    if (!NativeConfig.nativeEnabled()) return roots;
    var result = new ArrayList<RelNode>();
    for (var root : roots) result.add(lower(root));
    if (roots.isEmpty() || !SourceReusePolicy.enabled(roots.get(0))) return result;
    var counts = new IdentityHashMap<RelNode, Integer>();
    var seen = new IdentityHashMap<RelNode, Boolean>();
    for (var root : result) count(root, counts, seen);
    var shared = new IdentityHashMap<RelNode, RelNode>();
    return result.stream()
        .map(root -> share(root, counts, shared))
        .collect(java.util.stream.Collectors.toList());
  }

  private RelNode lower(RelNode node) {
    var known = rewritten.get(node);
    if (known != null) return known;
    if (node instanceof BatchPhysicalTableSourceScan) {
      var source = source((BatchPhysicalTableSourceScan) node);
      if (source.isPresent()) {
        var result = new BatchPhysicalNativeConnectorSource(node, source.get());
        rewritten.put(node, result);
        return result;
      }
    }
    if (node instanceof BatchPhysicalRowDataToArrow
        && ((BatchPhysicalRowDataToArrow) node).needsRowSource()) {
      rewritten.put(node, node);
      return node;
    }
    RelNode target = node;
    if (node instanceof BatchPhysicalLookupJoin) {
      var join = (BatchPhysicalLookupJoin) node;
      var temporal = NativePlannerExtensions.prepareLookupTable(join.temporalTable(), providers);
      if (temporal != join.temporalTable()) {
        target =
            FlinkLookupCompat.withBatchLookupSource(
                join, (TableSourceTable) temporal, join.getTraitSet(), join.getInput());
      }
    }

    if (node instanceof BatchPhysicalSink && !requiresRowSink(node.getInput(0))) {
      for (var provider : providers) {
        target = provider.prepareBatchSink((BatchPhysicalSink) target, config);
        var sink = provider.planBatchSink((BatchPhysicalSink) target, config);
        if (sink != null) {
          RelNode input = sink.input(target.getInput(0));
          if (sink.acceptsUnsortedPartitions()) {
            input = withoutPartitionSort((BatchPhysicalSink) target, input);
          }
          target = new BatchPhysicalNativeConnectorSink(target, input, sink);
          break;
        }
      }
    }
    var inputs = new ArrayList<RelNode>();
    boolean changed = target != node;
    for (var input : target.getInputs()) {
      var lowered = lower(input);
      if (node instanceof BatchPhysicalRowDataToArrow && lowered instanceof ColumnarOutput) {
        rewritten.put(node, lowered);
        return lowered;
      }
      if (node instanceof BatchPhysicalArrowToRowData && !(lowered instanceof ColumnarOutput)) {
        rewritten.put(node, lowered);
        return lowered;
      }
      if (target instanceof ColumnarInput) {
        if (lowered instanceof BatchPhysicalArrowToRowData) lowered = lowered.getInput(0);
        if (!(lowered instanceof ColumnarOutput))
          lowered = new BatchPhysicalRowDataToArrow(lowered);
      } else if (!(target instanceof BatchPhysicalRowDataToArrow)
          && lowered instanceof ColumnarOutput) {
        lowered = new BatchPhysicalArrowToRowData(lowered);
      }
      inputs.add(lowered);
      changed |= lowered != input;
    }
    var result = changed ? target.copy(target.getTraitSet(), inputs) : target;
    rewritten.put(node, result);
    return result;
  }

  private static boolean requiresRowSink(RelNode node) {
    RelNode candidate = node instanceof BatchPhysicalArrowToRowData ? node.getInput(0) : node;
    while (candidate instanceof BatchPhysicalNativeLimit
        || candidate instanceof BatchPhysicalNativeSort
        || candidate instanceof BatchPhysicalNativeExchange) candidate = candidate.getInput(0);
    return candidate instanceof BatchPhysicalNativeCalc
            && ((BatchPhysicalNativeCalc) candidate).requiresRowSink()
        || candidate instanceof BatchPhysicalRowDataToArrow
            && ((BatchPhysicalRowDataToArrow) candidate).hasByteStrings();
  }

  private static RelNode withoutPartitionSort(BatchPhysicalSink sink, RelNode input) {
    if (!(sink.contextResolvedTable().getResolvedTable() instanceof ResolvedCatalogTable)) {
      return input;
    }
    var table = (ResolvedCatalogTable) sink.contextResolvedTable().getResolvedTable();
    List<String> partitions = table.getPartitionKeys();
    if (partitions.isEmpty()) return input;
    // Compute lowering may already have substituted the sort below a row boundary.
    RelNode candidate = input instanceof BatchPhysicalArrowToRowData ? input.getInput(0) : input;
    if (candidate instanceof BatchPhysicalNativeSort) {
      var sort = (BatchPhysicalNativeSort) candidate;
      if (sort.isUnboundedOn(partitions)) return sort.getInput();
    }
    if (candidate instanceof BatchPhysicalSort) {
      var sort = (BatchPhysicalSort) candidate;
      var fields = sort.getRowType().getFieldNames();
      var collation = sort.getCollation().getFieldCollations();
      if (sort.offset == null
          && sort.fetch == null
          && !collation.isEmpty()
          && collation.stream()
              .allMatch(field -> partitions.contains(fields.get(field.getFieldIndex())))) {
        return sort.getInput();
      }
    }
    return input;
  }

  private static void count(
      RelNode node,
      IdentityHashMap<RelNode, Integer> counts,
      IdentityHashMap<RelNode, Boolean> seen) {
    if (seen.put(node, true) != null) return;
    for (var child : node.getInputs()) {
      counts.merge(child, 1, Integer::sum);
      count(child, counts, seen);
    }
  }

  private static RelNode share(
      RelNode node,
      IdentityHashMap<RelNode, Integer> counts,
      IdentityHashMap<RelNode, RelNode> shared) {
    var known = shared.get(node);
    if (known != null) return known;
    var inputs = new ArrayList<RelNode>();
    boolean changed = false;
    for (var child : node.getInputs()) {
      var replacement = share(child, counts, shared);
      inputs.add(replacement);
      changed |= child != replacement;
    }
    RelNode result = changed ? node.copy(node.getTraitSet(), inputs) : node;
    if (result instanceof BatchPhysicalNativeConnectorSource && counts.getOrDefault(node, 0) > 1) {
      // Flink clones reused relational inputs before reconstructing the DAG from digests.
      BatchPhysicalNativeSingleRel.allowSharedCopiesOf(result);
      result = new BatchPhysicalNativeShare(result, counts.get(node), NativeRelDigests.nextId());
    } else if (result instanceof BatchPhysicalNativeShare) {
      // Connector lowering can insert new sources inside a previously marked shared subtree.
      BatchPhysicalNativeSingleRel.allowSharedCopiesOf(result.getInput(0));
    }
    shared.put(node, result);
    return result;
  }
}
