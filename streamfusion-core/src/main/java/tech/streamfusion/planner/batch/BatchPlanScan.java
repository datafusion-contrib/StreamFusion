package tech.streamfusion.planner.batch;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalCalc;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalDynamicFilteringTableSourceScan;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalExchange;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalExpand;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalGroupAggregateBase;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalHashJoin;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalJoinBase;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalLimit;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalNestedLoopJoin;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalOverAggregate;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalRank;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSort;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSortLimit;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSortMergeJoin;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalUnion;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalWindowTableFunction;
import org.apache.flink.table.planner.plan.optimize.program.BatchOptimizeContext;
import org.apache.flink.table.planner.plan.optimize.program.FlinkOptimizeProgram;
import org.apache.flink.table.planner.plan.utils.SortUtil;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.streamfusion.Native;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.ExpressionPlanning;
import tech.streamfusion.planner.HostStringInputs;
import tech.streamfusion.planner.JsonStringIdentity;
import tech.streamfusion.planner.NativeConfig;
import tech.streamfusion.planner.common.BoundedArrowTypeCheck;
import tech.streamfusion.planner.common.CalcOutputTypeCheck;
import tech.streamfusion.planner.common.CalcSpec;
import tech.streamfusion.planner.common.EncodedExpression;
import tech.streamfusion.planner.common.NativeProbeFailure;
import tech.streamfusion.planner.common.NativeRelDigests;

/** Whitelist-first batch substitution; every interior computation must remain columnar. */
public class BatchPlanScan implements FlinkOptimizeProgram<BatchOptimizeContext> {
  private static final Logger LOG = LoggerFactory.getLogger(BatchPlanScan.class);
  private final List<String> reasons = new ArrayList<>();
  private final List<String> operators = new ArrayList<>();
  private int substitutions;
  private boolean completePlan;
  private boolean nativeJoinTasks;
  private RelNode byteLimitSource;
  private boolean limitPreservesStringCaches;
  private final java.util.Set<RelNode> serializedJsonSources =
      java.util.Collections.newSetFromMap(new IdentityHashMap<>());
  private java.util.function.Predicate<RelNode> nativeSources = node -> false;
  private final Map<RelNode, Integer> sharedConsumers = new IdentityHashMap<>();
  private final Map<RelNode, RelNode> sharedRewrites = new IdentityHashMap<>();

  @Override
  public RelNode optimize(RelNode root, BatchOptimizeContext context) {
    if (completePlan) return root;
    try (NativeConfig.Scope ignored =
        NativeConfig.usePlannerConfig(ShortcutUtils.unwrapTableConfig(root).getConfiguration())) {
      return optimizeRoots(List.of(root)).get(0);
    }
  }

  void allowNativeJoinTasks() {
    nativeJoinTasks = true;
  }

  void deferToCompletePlan() {
    completePlan = true;
  }

  List<RelNode> optimizeRoots(List<RelNode> roots) {
    return optimizeRoots(roots, java.util.function.UnaryOperator.identity());
  }

  List<RelNode> optimizeRoots(
      List<RelNode> roots, java.util.function.UnaryOperator<List<RelNode>> connectorBoundaries) {
    return optimizeRoots(roots, connectorBoundaries, node -> false);
  }

  List<RelNode> optimizeRoots(
      List<RelNode> roots,
      java.util.function.UnaryOperator<List<RelNode>> connectorBoundaries,
      java.util.function.Predicate<RelNode> nativeSource) {
    reasons.clear();
    operators.clear();
    substitutions = 0;
    if (!NativeConfig.nativeEnabled()) return roots;
    if (roots.stream().anyMatch(BatchPlanScan::usesDynamicFiltering)) {
      // Stock multiple-input fusion lets the filter arrive before the fact source reads splits.
      // An Arrow operator can disable that fusion for the whole graph, even on another branch.
      String reason = "batch: dynamic filtering requires Flink's source scheduling";
      recordFallback(reason);
      LOG.info("StreamFusion batch fallback: {}", reason);
      return roots;
    }
    nativeSources = nativeSource;
    List<RelNode> result = new ArrayList<>();
    for (RelNode root : roots) {
      RelNode candidate = root;
      Map<RelNode, CalcSpec> expressions = new IdentityHashMap<>();
      Map<RelNode, int[][]> sorts = new IdentityHashMap<>();
      Map<RelNode, BatchAggregateSpec> aggregates = new IdentityHashMap<>();
      boolean admitted;
      try {
        candidate = BatchCrossJoinRewrite.apply(BatchResidualPredicateRewrite.apply(root));
        if (tech.streamfusion.planner.common.SourceReusePolicy.enabled(candidate)) {
          candidate =
              org.apache.flink.table.planner.plan.reuse.SubplanReuser$.MODULE$
                  .reuseDuplicatedSubplan(
                      org.apache.flink.table.planner.utils.JavaScalaConversionUtil.toScala(
                          List.of(candidate)),
                      ShortcutUtils.unwrapTableConfig(candidate),
                      ShortcutUtils.unwrapContext(candidate),
                      ShortcutUtils.unwrapTypeFactory(candidate))
                  .head();
        }
        RelNode limit = candidate instanceof BatchPhysicalSink ? candidate.getInput(0) : candidate;
        byteLimitSource = completePlan ? retainedTextSource(limit) : null;
        limitPreservesStringCaches = byteLimitSource != null && onlyLimits(limit);
        serializedJsonSources.clear();
        if (completePlan) {
          var sources = java.util.Collections.newSetFromMap(new IdentityHashMap<RelNode, Boolean>());
          boolean aggregateConsumer = hasSerializedAggregate(candidate);
          if ((hasJoin(candidate) || aggregateConsumer)
              && serializedJsonConsumers(candidate, sources, aggregateConsumer))
            serializedJsonSources.addAll(sources);
        }
        admitted = admit(candidate, true, completePlan, expressions, sorts, aggregates, false);
      } catch (NoClassDefFoundError
          | NoSuchMethodError
          | NoSuchFieldError
          | AbstractMethodError
          | UnsatisfiedLinkError failure) {
        admitted = decline(NativeProbeFailure.reason(failure));
      }
      sharedConsumers.clear();
      sharedRewrites.clear();
      if (admitted && tech.streamfusion.planner.common.SourceReusePolicy.enabled(candidate))
        countSharedInputs(candidate, new IdentityHashMap<>());
      result.add(
          admitted && hasComputation(candidate)
              ? rewrite(candidate, expressions, sorts, aggregates)
              : root);
    }
    for (String reason : reasons) LOG.info("StreamFusion batch fallback: {}", reason);
    return connectorBoundaries.apply(result);
  }

  private static boolean usesDynamicFiltering(RelNode node) {
    return node instanceof BatchPhysicalDynamicFilteringTableSourceScan
        || node.getInputs().stream().anyMatch(BatchPlanScan::usesDynamicFiltering);
  }

  private boolean admit(
      RelNode node,
      boolean root,
      boolean rowExit,
      Map<RelNode, CalcSpec> expressions,
      Map<RelNode, int[][]> sorts,
      Map<RelNode, BatchAggregateSpec> aggregates,
      boolean retained) {
    operators.add(node.getClass().getSimpleName());
    if (!tech.streamfusion.planner.common.ArrowBoundaryTypes.convertibleRow(node.getRowType()))
      return decline("batch: unsupported Arrow boundary");
    if ((node instanceof BatchPhysicalRank
            || node instanceof BatchPhysicalOverAggregate
            || node instanceof BatchPhysicalExpand
            || node instanceof BatchPhysicalWindowTableFunction)
        && node.getRowType().getFieldList().stream()
            .anyMatch(
                field -> {
                  switch (field.getType().getSqlTypeName()) {
                    case ARRAY:
                    case MAP:
                    case MULTISET:
                    case ROW:
                      return true;
                    default:
                      return false;
                  }
                }))
      return decline("batch: nested payload is unverified for " + node.getRelTypeName());
    if (node.getInputs().isEmpty()) {
      return node == byteLimitSource || serializedJsonSources.contains(node)
          || HostStringInputs.guaranteesUtf8(node)
          || nativeSources.test(node)
          || decline("batch: row source STRING has no verified UTF-8 or byte representation");
    }
    if (!(root && node instanceof BatchPhysicalSink)) {
      if (node instanceof BatchPhysicalCalc) {
        var calc = (BatchPhysicalCalc) node;
        if (!NativeConfig.operatorEnabled("calc")
            || calc.getProgram().getCondition() != null && !NativeConfig.operatorEnabled("filter"))
          return decline("batch Calc/filter: operator disabled");
        if (ExpressionPlanning.unverifiedInput(calc))
          return decline("batch Calc: unverified input representation");
        var encoded = ExpressionPlanning.encodeCalc(calc);
        if (encoded == null) {
          String reason = ExpressionPlanning.reasonForCalc(calc);
          if (reason.equals(
              "Fallible expressions under AND/OR require Flink's row short-circuiting"))
            encoded = ExpressionPlanning.encodeHostCalc(calc, reason);
        }
        if (encoded == null)
          return decline("batch Calc: " + ExpressionPlanning.reasonForCalc(calc));
        boolean fromRows = calc.getInput().getInputs().isEmpty() && !nativeSources.test(calc.getInput());
        boolean nestedProjection = rowExit && fromRows && projectsNestedStrings(calc);
        boolean jsonProjection = rowExit && fromRows && JsonStringIdentity.scalarJsonProjection(calc);
        boolean preserveCollections = nestedProjection
            || jsonProjection && encoded.requiresCollectionRepresentation();
        if (encoded.requiresCollectionRepresentation() && !preserveCollections)
          return decline("batch Calc: collection representation is unsupported");
        int[] byteInputs = preserveCollections ? characterColumns(calc.getInput())
            : textInputs(calc, encoded, rowExit);
        if (byteInputs.length == 0
            && encoded.requiresOriginalStringInputs()
            && allNativeSources(calc.getInput()))
          encoded =
              ExpressionPlanning.encodeHostCalc(
                  calc, "flat native UTF-8 inputs require generated Flink string evaluation");
        if (encoded != null && byteInputs.length == 0 && encoded.requiresOriginalStringInputs()
            && hasOnlyTextEdits(calc, true))
          encoded = ExpressionPlanning.encodeHostCalc(calc, "verified ASCII case conversion");
        if (encoded == null || byteInputs.length == 0 && encoded.requiresOriginalStringInputs())
          return decline("batch Calc: original Java string-cache inputs are unverified");
        for (int projection = 0; projection < encoded.projectionRoots().length; projection++) {
          if (encoded.isBinaryStringProjection(projection)
              || encoded.isVariableBinaryProjection(projection))
            return decline("batch Calc: legacy binary result boundaries are unverified");
        }
        var specification =
            CalcSpec.check(
                calc.getInput().getRowType(),
                FlinkTypeFactory.toLogicalRowType(calc.getRowType()),
                encoded,
                retained,
                byteInputs,
                byteInputs.length != 0,
                preserveCollections);
        if (!specification.isAccepted()) return decline("batch Calc: " + specification.reason());
        expressions.put(node, specification.value());
      } else if (node instanceof BatchPhysicalRank) {
        if (!NativeConfig.operatorEnabled("rank")) return decline("batch Rank: disabled");
        var spec = BatchWindowSpec.createRank((BatchPhysicalRank) node);
        if (spec == null || !spec.nativeSupported(node))
          return decline("batch Rank: unverified range, function or native schema");
        retained = true;
      } else if (node instanceof BatchPhysicalOverAggregate) {
        if (!NativeConfig.operatorEnabled("overAggregate")) return decline("batch OVER: disabled");
        var spec = BatchWindowSpec.create((BatchPhysicalOverAggregate) node);
        if (spec == null) return decline("batch OVER: unverified function, frame or input layout");
        if (!spec.nativeSupported((BatchPhysicalOverAggregate) node))
          return decline("batch OVER: native schema or function mapping is unsupported");
        retained = true;
      } else if (node instanceof BatchPhysicalWindowTableFunction) {
        if (!NativeConfig.operatorEnabled("windowTableFunction"))
          return decline("batch window table function: disabled");
        if (BatchPhysicalNativeWindowTableFunction.Assignment.create(
                (BatchPhysicalWindowTableFunction) node)
            == null)
          return decline("batch window table function: unverified interval, clock or layout");
      } else if (node instanceof BatchPhysicalExpand) {
        if (!NativeConfig.operatorEnabled("expand")) return decline("batch Expand: disabled");
        if (expandProjections((BatchPhysicalExpand) node) == null)
          return decline("batch Expand: projection or Arrow representation is unsupported");
        retained = true;
      } else if (node instanceof BatchPhysicalUnion && ((BatchPhysicalUnion) node).all) {
        if (!NativeConfig.operatorEnabled("union")) return decline("batch UNION ALL: disabled");
      } else if (node instanceof BatchPhysicalGroupAggregateBase) {
        if (!NativeConfig.operatorEnabled("groupAggregate"))
          return decline("batch aggregate: disabled");
        var aggregate = (BatchPhysicalGroupAggregateBase) node;
        String unsupported = BatchAggregateSpec.unsupportedReason(aggregate);
        if (unsupported != null) return decline("batch aggregate: " + unsupported);
        var specification = BatchAggregateSpec.create(aggregate);
        if (!specification.nativeSupported(
            aggregate, projectsUnusedRowSource(aggregate.getInput(), specification)))
          return decline("batch aggregate: native state/schema mapping is unsupported");
        aggregates.put(node, specification);
        retained = true;
      } else if ((node instanceof BatchPhysicalHashJoin
          || node instanceof BatchPhysicalNestedLoopJoin
          || node instanceof BatchPhysicalSortMergeJoin)) {
        if (!nativeJoinTasks)
          return decline("batch join: deployed planner required for Arrow input scheduling");
        if (!NativeConfig.operatorEnabled("join")) return decline("batch join: disabled");
        var join = (BatchPhysicalJoinBase) node;
        String reason = BatchJoinSpec.unsupportedReason(join);
        if (reason != null) return decline("batch join: " + reason);
        if (!new BatchJoinSpec(join).nativeSupported(join))
          return decline("batch join: native schema/key mapping is unsupported");
        retained = true;
      } else if (node instanceof BatchPhysicalLimit) {
        if (!NativeConfig.operatorEnabled("limit")) return decline("batch Limit: disabled");
        var limit = (Sort) node;
        long start = SortUtil.getLimitStart(limit.offset),
            end = SortUtil.getLimitEnd(limit.offset, limit.fetch);
        if (start < 0 || end < start) return decline("batch Limit: invalid bounds");
        retained = true;
      } else if (isSort(node)) {
        if (!NativeConfig.operatorEnabled("sort")) return decline("batch sort: disabled");
        if (!BoundedArrowTypeCheck.supported(node.getRowType()))
          return decline("batch sort: retained Arrow representation is unsupported");
        retained = true;
        var sort = (Sort) node;
        if (node instanceof BatchPhysicalSortLimit) {
          if (!Native.supportsBoundedSorterLimits())
            return decline("batch sort: bounded limits unavailable");
          long start = SortUtil.getLimitStart(sort.offset);
          long end = SortUtil.getLimitEnd(sort.offset, sort.fetch);
          if (start < 0 || end < start || end == Long.MAX_VALUE)
            return decline("batch sort: invalid or unsupported limit bounds");
        }
        var collations = sort.getCollation().getFieldCollations();
        int[] columns = new int[collations.size()];
        int[] flags = new int[collations.size()];
        for (int index = 0; index < collations.size(); index++) {
          var field = collations.get(index);
          if (!BatchAggregateSpec.groupingKey(
              sort.getInput()
                  .getRowType()
                  .getFieldList()
                  .get(field.getFieldIndex())
                  .getType()
                  .getSqlTypeName())) return decline("batch sort: unverified ordering key type");
          if (field.nullDirection == RelFieldCollation.NullDirection.UNSPECIFIED)
            return decline("batch sort: unspecified NULL order");
          if (field.getDirection() != RelFieldCollation.Direction.ASCENDING
              && field.getDirection() != RelFieldCollation.Direction.DESCENDING
              && field.getDirection() != RelFieldCollation.Direction.STRICTLY_ASCENDING
              && field.getDirection() != RelFieldCollation.Direction.STRICTLY_DESCENDING)
            return decline("batch sort: unsupported key direction");
          columns[index] = field.getFieldIndex();
          flags[index] =
              (field.getDirection().isDescending() ? 1 : 0)
                  | (field.nullDirection == RelFieldCollation.NullDirection.FIRST ? 2 : 0);
        }
        int[] byteKeys = byteLimitSource == null ? new int[0] : characterColumns(sort.getInput());
        if (!BoundedArrowTypeCheck.keysSupported(
            sort.getInput().getRowType(), columns, flags, byteKeys))
          return decline("batch sort: native key mapping is unsupported");
        sorts.put(node, new int[][] {columns, flags});
      } else if (node instanceof BatchPhysicalExchange) {
        var distribution = ((BatchPhysicalExchange) node).getDistribution();
        if (distribution.getType() == RelDistribution.Type.HASH_DISTRIBUTED) {
          for (int key : distribution.getKeys()) {
            var type = node.getRowType().getFieldList().get(key).getType().getSqlTypeName();
            if (!BatchAggregateSpec.groupingKey(type) && !BatchAggregateSpec.floating(type))
              return decline("batch exchange: unverified hash key type");
          }
        } else if (distribution.getType() != RelDistribution.Type.SINGLETON
            && distribution.getType() != RelDistribution.Type.BROADCAST_DISTRIBUTED)
          return decline(
              "batch exchange: only blocking SINGLETON, HASH and BROADCAST are verified");
      } else {
        return decline("batch: unsupported interior operator " + node.getRelTypeName());
      }
    }
    for (RelNode input : node.getInputs()) {
      var calc = expressions.get(node);
      var aggregate = aggregates.get(node);
      if (calc != null && calc.byteInputs().length != 0
          || aggregate != null && projectsUnusedRowSource(input, aggregate)) continue;
      if (!admit(
          input,
          false,
          root && node instanceof BatchPhysicalSink,
          expressions,
          sorts,
          aggregates,
          retained)) return false;
    }
    return true;
  }

  private RelNode rewrite(
      RelNode node,
      Map<RelNode, CalcSpec> expressions,
      Map<RelNode, int[][]> sorts,
      Map<RelNode, BatchAggregateSpec> aggregates) {
    RelNode cached = sharedRewrites.get(node);
    if (cached != null) return cached;
    RelNode result = rewriteNode(node, expressions, sorts, aggregates);
    int consumers = sharedConsumers.getOrDefault(node, 0);
    if (consumers > 1
        && result instanceof ColumnarOutput
        && (!(result instanceof BatchPhysicalNativeExchange)
            || ((BatchPhysicalNativeExchange) result).isHashPartitioned())
        && BatchPhysicalNativeSingleRel.allowSharedCopiesOf(result)) {
      if (result instanceof BatchPhysicalNativeExchange) {
        // Keep the distribution visible to its consumers and share the producer before the shuffle.
        if (!(result.getInput(0) instanceof BatchPhysicalNativeShare)) {
          var share =
              new BatchPhysicalNativeShare(result.getInput(0), consumers, NativeRelDigests.nextId());
          result = result.copy(result.getTraitSet(), List.of(share));
        }
      } else {
        result = new BatchPhysicalNativeShare(result, consumers, NativeRelDigests.nextId());
      }
      sharedRewrites.put(node, result);
    }
    return result;
  }

  private void countSharedInputs(RelNode node, Map<RelNode, Boolean> visited) {
    if (visited.put(node, true) != null) return;
    var local = new IdentityHashMap<RelNode, Boolean>();
    for (RelNode input : node.getInputs()) {
      if (local.put(input, true) != null) {
        sharedConsumers.put(input, Integer.MIN_VALUE);
      } else sharedConsumers.merge(input, 1, Integer::sum);
      countSharedInputs(input, visited);
    }
  }

  private RelNode rewriteNode(
      RelNode node,
      Map<RelNode, CalcSpec> expressions,
      Map<RelNode, int[][]> sorts,
      Map<RelNode, BatchAggregateSpec> aggregates) {
    if (node.getInputs().isEmpty()) return node;
    List<RelNode> inputs = new ArrayList<>();
    boolean columnar = isComputation(node) || node instanceof BatchPhysicalExchange;
    for (RelNode input : node.getInputs()) {
      RelNode rewritten = rewrite(input, expressions, sorts, aggregates);
      if (columnar && !(rewritten instanceof ColumnarOutput)) {
        var calc = expressions.get(node);
        var aggregate = aggregates.get(node);
        rewritten =
            new BatchPhysicalRowDataToArrow(
                rewritten,
                input == byteLimitSource ? characterColumns(input)
                    : calc == null ? new int[0] : calc.byteInputs(),
                input == byteLimitSource ? limitPreservesStringCaches
                    : calc != null && calc.preservesStringCaches(),
                calc != null && calc.preservesInputCollections(),
                aggregate != null && projectsUnusedRowSource(input, aggregate));
      } else if (!columnar && rewritten instanceof ColumnarOutput)
        rewritten = new BatchPhysicalArrowToRowData(rewritten);
      inputs.add(rewritten);
    }
    if (node instanceof BatchPhysicalCalc) {
      substitutions++;
      return new BatchPhysicalNativeCalc(
          (BatchPhysicalCalc) node, inputs.get(0), expressions.get(node));
    }
    if (node instanceof BatchPhysicalOverAggregate || node instanceof BatchPhysicalRank) {
      substitutions++;
      var spec =
          node instanceof BatchPhysicalRank
              ? BatchWindowSpec.createRank((BatchPhysicalRank) node)
              : BatchWindowSpec.create((BatchPhysicalOverAggregate) node);
      var input = inputs.get(0);
      if (spec.partition.length != 0
          && (!(input instanceof BatchPhysicalNativeExchange)
              || !((BatchPhysicalNativeExchange) input).partitions(spec.partition)))
        input = new BatchPhysicalNativeExchange(input, input, spec.partition);
      return new BatchPhysicalNativeWindow(node, input, spec);
    }
    if (node instanceof BatchPhysicalWindowTableFunction) {
      substitutions++;
      return new BatchPhysicalNativeWindowTableFunction(
          node,
          inputs.get(0),
          BatchPhysicalNativeWindowTableFunction.Assignment.create(
              (BatchPhysicalWindowTableFunction) node));
    }
    if (node instanceof BatchPhysicalExpand) {
      substitutions++;
      return new BatchPhysicalNativeExpand(
          node, inputs.get(0), expandProjections((BatchPhysicalExpand) node));
    }
    if (node instanceof BatchPhysicalUnion) {
      substitutions++;
      return new BatchPhysicalNativeUnion((BatchPhysicalUnion) node, inputs);
    }
    if (node instanceof BatchPhysicalGroupAggregateBase) {
      substitutions++;
      var specification = aggregates.get(node);
      RelNode input = inputs.get(0);
      // Stock HASH traits can elide an exchange, but do not establish our Arrow hash routing.
      if (specification.finalOutput
          && specification.keys.length != 0
          && (!(input instanceof BatchPhysicalNativeExchange)
              || !((BatchPhysicalNativeExchange) input).partitions(specification.keys)))
        input = new BatchPhysicalNativeExchange(input, input, specification.keys);
      return new BatchPhysicalNativeAggregate(node, input, specification);
    }
    if ((node instanceof BatchPhysicalHashJoin
        || node instanceof BatchPhysicalNestedLoopJoin
        || node instanceof BatchPhysicalSortMergeJoin)) {
      substitutions++;
      var spec = new BatchJoinSpec((BatchPhysicalJoinBase) node);
      if (!spec.broadcast && !spec.nestedLoop) {
        for (int port = 0; port < 2; port++) {
          var input = inputs.get(port);
          int[] keys = port == 0 ? spec.leftKeys : spec.rightKeys;
          if (!(input instanceof BatchPhysicalNativeExchange)
              || !((BatchPhysicalNativeExchange) input).partitions(keys))
            inputs.set(port, new BatchPhysicalNativeExchange(input, input, keys));
        }
      }
      return new BatchPhysicalNativeJoin(node, inputs.get(0), inputs.get(1), spec);
    }
    if (node instanceof BatchPhysicalLimit) {
      substitutions++;
      return new BatchPhysicalNativeLimit((Sort) node, inputs.get(0));
    }
    if (isSort(node)) {
      substitutions++;
      var encoded = sorts.get(node);
      return new BatchPhysicalNativeSort((Sort) node, inputs.get(0), encoded[0], encoded[1]);
    }
    if (node instanceof BatchPhysicalExchange) {
      substitutions++;
      return new BatchPhysicalNativeExchange(node, inputs.get(0));
    }
    return node.copy(node.getTraitSet(), inputs);
  }

  private boolean allNativeSources(RelNode node) {
    if (node.getInputs().isEmpty()) return nativeSources.test(node);
    return node.getInputs().stream().allMatch(this::allNativeSources);
  }

  private boolean projectsUnusedRowSource(RelNode input, BatchAggregateSpec aggregate) {
    return aggregate.readsNoInputFields()
        && input.getInputs().isEmpty()
        && !HostStringInputs.guaranteesUtf8(input)
        && !nativeSources.test(input);
  }

  private int[] textInputs(BatchPhysicalCalc calc, EncodedExpression encoded, boolean rowExit) {
    var input = calc.getInput();
    if (!rowExit
        || !encoded.requiresOriginalStringInputs()
        || !input.getInputs().isEmpty()
        || nativeSources.test(input)
        || !encoded.udfBinding().isEmpty()) return new int[0];
    if (hasNestedText(input) || !hasOnlyTextEdits(calc, false)) return new int[0];
    return characterColumns(calc.getInput());
  }

  private static int[] characterColumns(RelNode input) {
    var fields = input.getRowType().getFieldList();
    return java.util.stream.IntStream.range(0, fields.size())
        .filter(i -> JsonStringIdentity.containsCharacter(fields.get(i).getType()))
        .toArray();
  }

  /** Retained byte strings reach the stock row exit through limits and binary sorts. */
  private RelNode retainedTextSource(RelNode root) {
    if (!(root instanceof BatchPhysicalLimit) && !isSort(root)) return null;
    RelNode node = root;
    while (node instanceof BatchPhysicalLimit || isSort(node)
        || node instanceof BatchPhysicalExchange
            && ((BatchPhysicalExchange) node).getDistribution().getType()
                == RelDistribution.Type.SINGLETON) {
      node = node.getInput(0);
    }
    return HostStringInputs.isFilesystemJson(node)
            && JsonStringIdentity.containsCharacter(node.getRowType())
            && !hasNestedText(node)
            && !nativeSources.test(node)
        ? node
        : null;
  }

  private static boolean hasJoin(RelNode node) {
    return node instanceof BatchPhysicalJoinBase
        || node.getInputs().stream().anyMatch(BatchPlanScan::hasJoin);
  }

  private static boolean hasSerializedAggregate(RelNode node) {
    return node instanceof BatchPhysicalGroupAggregateBase
        || node instanceof BatchPhysicalOverAggregate
        || node instanceof BatchPhysicalRank
        || node.getInputs().stream().anyMatch(BatchPlanScan::hasSerializedAggregate);
  }

  private boolean serializedJsonConsumers(
      RelNode node, java.util.Set<RelNode> sources, boolean aggregateConsumer) {
    if (node.getInputs().isEmpty()) {
      if (HostStringInputs.isFilesystemJson(node) && !hasNestedText(node)) {
        sources.add(node);
        return true;
      }
      return HostStringInputs.guaranteesUtf8(node) || nativeSources.test(node);
    }
    if (node instanceof BatchPhysicalCalc) {
      var program = ((BatchPhysicalCalc) node).getProgram();
      if (program.getCondition() != null || program.getProjectList().stream()
          .map(program::expandLocalRef).anyMatch(project -> !(project instanceof RexInputRef)))
        return false;
    } else if (node instanceof BatchPhysicalJoinBase) {
      var join = (BatchPhysicalJoinBase) node;
      var keys = join.joinSpec();
      if (join instanceof BatchPhysicalNestedLoopJoin || keys.getLeftKeys().length == 0
          || keys.getNonEquiCondition().isPresent()) return false;
      for (int key : keys.getLeftKeys())
        if (!SqlTypeFamily.INTEGER.contains(join.getLeft().getRowType().getFieldList().get(key).getType()))
          return false;
      for (int key : keys.getRightKeys())
        if (!SqlTypeFamily.INTEGER.contains(join.getRight().getRowType().getFieldList().get(key).getType()))
          return false;
    } else if (node instanceof BatchPhysicalGroupAggregateBase
        || node instanceof BatchPhysicalOverAggregate
        || node instanceof BatchPhysicalRank) {
      if (!aggregateConsumer) return false;
    } else if (isSort(node) && !aggregateConsumer) {
      for (var field : ((Sort) node).getCollation().getFieldCollations())
        if (JsonStringIdentity.containsCharacter(node.getRowType().getFieldList()
            .get(field.getFieldIndex()).getType())) return false;
    } else if (!(isSort(node) || node instanceof BatchPhysicalSink
        || node instanceof BatchPhysicalExchange || node instanceof BatchPhysicalLimit)) return false;
    // Joins, grouping keys and the sort feeding OVER materialize binary rows. JSON's Java-text
    // decoder supplies valid encoded bytes; its optional cache is not retained by those consumers.
    return node.getInputs().stream()
        .allMatch(input -> serializedJsonConsumers(input, sources, aggregateConsumer));
  }

  private static boolean onlyLimits(RelNode node) {
    while (node instanceof BatchPhysicalLimit) node = node.getInput(0);
    return node.getInputs().isEmpty();
  }

  private static boolean hasNestedText(RelNode input) {
    return input.getRowType().getFieldList().stream().anyMatch(field ->
        JsonStringIdentity.containsCharacter(field.getType())
            && !SqlTypeFamily.CHARACTER.contains(field.getType()));
  }

  private static boolean projectsNestedStrings(BatchPhysicalCalc calc) {
    var program = calc.getProgram();
    if (!hasNestedText(calc.getInput()) || program.getCondition() != null) return false;
    var projections = program.getProjectList().stream().map(program::expandLocalRef)
        .collect(java.util.stream.Collectors.toList());
    return projections.stream().anyMatch(project ->
            project instanceof org.apache.calcite.rex.RexFieldAccess
                && SqlTypeFamily.CHARACTER.contains(project.getType()))
        && projections.stream().allMatch(project -> {
          var type = project.getType();
          return !type.isStruct() && type.getComponentType() == null && type.getKeyType() == null
              && ExpressionPlanning.projectedInput(project) >= 0;
        });
  }

  private static boolean hasOnlyTextEdits(BatchPhysicalCalc calc, boolean requireAscii) {
    var program = calc.getProgram();
    return program.getCondition() == null && program.getProjectList().stream()
        .map(program::expandLocalRef)
        .allMatch(project -> safeTextEdit(project, calc.getInput(), requireAscii));
  }

  private static boolean safeTextEdit(RexNode expression, RelNode input, boolean requireAscii) {
    if (expression instanceof RexInputRef)
      return !requireAscii || !SqlTypeFamily.CHARACTER.contains(expression.getType())
          || BatchAggregateSpec.asciiProducer(input, ((RexInputRef) expression).getIndex());
    if (expression instanceof org.apache.calcite.rex.RexLiteral) {
      var literal = (org.apache.calcite.rex.RexLiteral) expression;
      return !requireAscii || literal.isNull() || !SqlTypeFamily.CHARACTER.contains(literal.getType())
          || literal.getValueAs(String.class).chars().allMatch(unit -> unit < 128);
    }
    if (!(expression instanceof RexCall)) return false;
    var call = (RexCall) expression;
    return (call.getOperator() == SqlStdOperatorTable.UPPER
            || call.getOperator() == SqlStdOperatorTable.LOWER
            || call.getOperator().getName().equals("REVERSE")
                && tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator()) == null
                && (HostStringInputs.guaranteesUtf8(input)
                    || HostStringInputs.isFilesystemJson(input))
            || call.getOperator().getName().equals("CONCAT")
                && tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator()) == null)
        && call.getOperands().stream().allMatch(arg -> safeTextEdit(arg, input, requireAscii));
  }

  private static boolean isComputation(RelNode node) {
    return node instanceof BatchPhysicalCalc
        || node instanceof BatchPhysicalUnion
        || node instanceof BatchPhysicalExpand
        || node instanceof BatchPhysicalWindowTableFunction
        || node instanceof BatchPhysicalOverAggregate
        || node instanceof BatchPhysicalRank
        || node instanceof BatchPhysicalLimit
        || node instanceof BatchPhysicalGroupAggregateBase
        || node instanceof BatchPhysicalJoinBase
        || isSort(node);
  }

  private static boolean hasComputation(RelNode node) {
    return isComputation(node) || node.getInputs().stream().anyMatch(BatchPlanScan::hasComputation);
  }

  private static List<EncodedExpression> expandProjections(BatchPhysicalExpand expand) {
    var result = new ArrayList<EncodedExpression>();
    for (var projection : expand.projects()) {
      // Flink's physical grouping-set expansion consists of input references and typed literals.
      if (projection.stream()
          .anyMatch(
              p ->
                  !(p instanceof org.apache.calcite.rex.RexInputRef)
                      && !(p instanceof org.apache.calcite.rex.RexLiteral))) return null;
      var encoded =
          ExpressionPlanning.encodeProjections(projection, expand.getRowType().getFieldNames());
      if (encoded == null
          || encoded.requiresCollectionRepresentation()
          || encoded.requiresOriginalStringInputs()
          || !encoded.udfBinding().isEmpty()
          || CalcOutputTypeCheck.retainedMismatch(
                  encoded, expand.getInput().getRowType(), expand.getRowType())
              != null) return null;
      result.add(encoded);
    }
    return result.isEmpty() ? null : result;
  }

  private static boolean isSort(RelNode node) {
    return node instanceof BatchPhysicalSort || node instanceof BatchPhysicalSortLimit;
  }

  private boolean decline(String reason) {
    recordFallback(reason);
    return false;
  }

  private void recordFallback(String reason) {
    reasons.add(reason);
  }

  public int substitutions() {
    return substitutions;
  }

  public List<String> operatorTypes() {
    return List.copyOf(operators);
  }

  public List<String> fallbackReasons() {
    return List.copyOf(reasons);
  }

  public String explainSummary() {
    return "StreamFusion batch: "
        + substitutions
        + " native substitutions; fallback reasons="
        + reasons;
  }
}
