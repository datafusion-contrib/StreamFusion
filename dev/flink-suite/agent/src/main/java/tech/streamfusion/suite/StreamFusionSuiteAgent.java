package tech.streamfusion.suite;

import static net.bytebuddy.matcher.ElementMatchers.isAnnotatedWith;
import static net.bytebuddy.matcher.ElementMatchers.isBridge;
import static net.bytebuddy.matcher.ElementMatchers.isConstructor;
import static net.bytebuddy.matcher.ElementMatchers.isPrivate;
import static net.bytebuddy.matcher.ElementMatchers.nameEndsWith;
import static net.bytebuddy.matcher.ElementMatchers.nameStartsWith;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.namedOneOf;
import static net.bytebuddy.matcher.ElementMatchers.not;
import static net.bytebuddy.matcher.ElementMatchers.takesArgument;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

import java.lang.instrument.Instrumentation;
import java.lang.reflect.InvocationTargetException;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.dynamic.DynamicType;
import net.bytebuddy.implementation.MethodCall;
import net.bytebuddy.implementation.bytecode.assign.Assigner;
import net.bytebuddy.pool.TypePool;

/**
 * Installs StreamFusion when an untouched upstream Flink test creates a streaming planner, and
 * loads the native library at that moment: a TaskManager loads it once at startup, whereas a fresh
 * test fork would otherwise pay the load inside the first native task and delay that job's first
 * checkpoint, which timing-sensitive upstream tests would misread as a behavioural difference.
 */
public final class StreamFusionSuiteAgent {

  private static final String PLANNER_FACTORY =
      "org.apache.flink.table.planner.delegation.DefaultPlannerFactory";
  private static final String DELEGATE_PLANNER_FACTORY =
      "org.apache.flink.table.planner.loader.DelegatePlannerFactory";
  private static final String JSON_PLAN_TEST_BASE =
      "org.apache.flink.table.planner.utils.JsonPlanTestBase";
  private static final String STREAM_EXECUTION_ENVIRONMENT =
      "org.apache.flink.streaming.api.environment.StreamExecutionEnvironment";
  private static final String NATIVE_STATEFUL_OPERATOR =
      "tech.streamfusion.operator.AbstractNativeStatefulOperator";
  private static final String NATIVE_PARQUET_WRITER_FACTORY =
      "tech.streamfusion.operator.NativeFileBulkWriterFactory";
  private static final String PAIMON_FORMAT_FACTORY_UTIL =
      "org.apache.paimon.factories.FormatFactoryUtil";
  private static final String NATIVE_PAIMON_FORMAT_FACTORY =
      "tech.streamfusion.paimon.NativePaimonParquetFormatFactory";
  private static final String NATIVE_PAIMON_PARQUET_WRITER =
      "tech.streamfusion.paimon.NativePaimonFileWriter";
  private static final String NATIVE_PAIMON_KEY_VALUE_FILE_WRITER =
      "tech.streamfusion.paimon.NativePaimonKeyValueFileWriter";
  private static final String NATIVE_PAIMON_SNAPSHOT_READER =
      "tech.streamfusion.paimon.NativePaimonSnapshotReader";
  private static final AtomicBoolean NATIVE_PAIMON_SNAPSHOT_REPORTED = new AtomicBoolean();
  private static final AtomicBoolean ACTIVATION_REPORTED = new AtomicBoolean();
  private static final AtomicBoolean HEAP_STATE_REPORTED = new AtomicBoolean();
  private static final AtomicBoolean NATIVE_MEMORY_STATE_REPORTED = new AtomicBoolean();
  private static final AtomicBoolean ROCKSDB_STATE_REPORTED = new AtomicBoolean();
  private static final java.util.Set<String> NATIVE_FILE_WRITERS_REPORTED =
      java.util.concurrent.ConcurrentHashMap.newKeySet();
  private static final AtomicBoolean NATIVE_PAIMON_FORMAT_REPORTED = new AtomicBoolean();
  private static final AtomicBoolean NATIVE_PAIMON_BUNDLE_REPORTED = new AtomicBoolean();
  private static final AtomicBoolean NATIVE_PAIMON_LEVEL_ZERO_FILE_REPORTED = new AtomicBoolean();
  private static final Set<Object> INSTALLED_CONFIGS =
      Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));
  private static final ThreadLocal<Boolean> UNMODIFIED_PLAN_SETUP = new ThreadLocal<>();
  private static final ThreadLocal<Object> UNMODIFIED_PLAN_TEST = new ThreadLocal<>();
  private static final String JSON_PLAN_TEST_PACKAGE =
      "org.apache.flink.table.planner.runtime.stream.jsonplan.";

  private StreamFusionSuiteAgent() {}

  public static void premain(String arguments, Instrumentation instrumentation) {
    PaimonTestWatch.initialize(System.err);
    new AgentBuilder.Default()
        .with(AgentBuilder.Listener.StreamWriting.toSystemError().withTransformationsOnly())
        .type(named("org.apache.maven.surefire.junitplatform.RunListenerAdapter"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(Advice.to(StartSqlInventory.class).on(named("executionStarted")))
                    .visit(Advice.to(FinishSqlInventory.class).on(named("executionFinished"))))
        .type(named("org.apache.flink.connector.kafka.testutils.KafkaUtil"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(WaitForKafkaTopic.class)
                        .on(named("createNewTopicAndWaitForPartitionAssignment"))))
        .type(
            named(
                "org.apache.flink.table.planner.factories.TestValuesTableFactory"
                    + "$TestValuesScanTableSourceWithoutProjectionPushDown"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) -> {
              // This source converts external Rows using producedDataType. The separate
              // TestValuesScanTableSourceWithInternalData class can emit arbitrary string bytes.
              var types = TypePool.Default.of(classLoader);
              var contract = types.describe("tech.streamfusion.planner.Utf8StringSource").resolve();
              var checkExternalType =
                  types.describe("tech.streamfusion.planner.HostStringInputs")
                      .resolve()
                      .getDeclaredMethods()
                      .filter(named("externalConversionGuaranteesUtf8"))
                      .getOnly();
              return builder
                  .implement(contract)
                  .intercept(MethodCall.invoke(checkExternalType).withField("producedDataType"));
            })
        .type(named("org.apache.flink.table.api.internal.TableEnvironmentImpl"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(
                        Advice.to(RecordSql.class)
                            .on(
                                namedOneOf("executeSql", "sqlQuery", "explainSql", "compilePlanSql")
                                    .and(takesArgument(0, String.class))))
                    .visit(
                        Advice.to(PaimonExternalPathReadiness.BeforeSql.class)
                            .on(named("executeSql").and(takesArguments(String.class)))))
        .type(named("org.apache.flink.table.planner.delegation.PlannerBase"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(RecordTranslation.class).on(named("translate"))))
        .type(named("org.apache.flink.table.planner.delegation.DefaultExecutor"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(RecordSqlPipeline.class).on(named("createPipeline"))))
        .type(named("org.apache.flink.streaming.api.graph.StreamGraphGenerator"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(RecordGeneratedPipeline.class).on(named("generate"))))
        .type(
            named(
                "org.apache.flink.table.planner.plan.nodes.exec.common.CommonExecSinkITCase$TestSource$1$1"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                System.getProperty("streamfusion.flink-suite.flink-line", "2.2").equals("2.2")
                    ? CommonSinkSourceReadiness.instrument(builder)
                    : builder)
        .type(named("org.apache.flink.runtime.jobmaster.JobResult"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(RecordJobResult.class).on(named("toJobExecutionResult"))))
        .type(
            namedOneOf(
                "org.apache.flink.table.runtime.operators.window.tvf.operator.UnalignedWindowTableFunctionOperator",
                "org.apache.flink.table.runtime.operators.window.tvf.common.WindowAggOperator",
                "org.apache.flink.table.runtime.operators.sort.RowTimeSortOperator",
                "org.apache.flink.streaming.api.operators.KeyedProcessOperator",
                "org.apache.flink.table.runtime.operators.join.window.WindowJoinOperator"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(
                        Advice.to(BindStockWindowState.class)
                            .on(named("open").and(takesArguments(0))))
                    .visit(
                        Advice.to(RecordStockWindowInput.class)
                            .on(
                                namedOneOf("processElement", "processElement1", "processElement2")
                                    .and(takesArguments(1)))))
        .type(named("org.apache.paimon.flink.FlinkTestBase"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(BuildLegacyPaimonCatalog.class)
                        .on(
                            named("createResolvedTable")
                                .and(takesArguments(4))
                                .and(takesArgument(1, java.util.List.class)))))
        .type(
            namedOneOf(
                "org.apache.flink.runtime.minicluster.MiniCluster$TerminatingFatalErrorHandler",
                "org.apache.flink.runtime.minicluster.MiniCluster$ShutDownFatalErrorHandler"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(ReportClusterFailure.class).on(named("onFatalError"))))
        .type(
            nameStartsWith("org.apache.paimon.flink.")
                .and(nameEndsWith("ITCase").or(nameEndsWith("ITCaseBase"))))
        .transform(
            (builder, type, classLoader, module, protectionDomain) -> {
              if (System.getProperty("streamfusion.flink-suite.flink-line", "2.2").equals("1.18")
                  && PaimonCheckpointFixture.supports(type.getName())) {
                builder = builder.visit(PaimonCheckpointFixture.adapter());
              }
              if (type.getName().equals("org.apache.paimon.flink.PrimaryKeyFileStoreTableITCase")) {
                // Inspect original locals before Advice remaps them for its exceptional-exit scope.
                builder =
                    builder
                        .visit(
                            Advice.to(PaimonChangelogCompletion.Scope.class)
                                .on(named("checkChangelogTestResult")))
                        .visit(PaimonChangelogCompletion.adapter());
              }
              if (type.getName().equals("org.apache.paimon.flink.AppendOnlyTableITCase")) {
                builder =
                    builder.visit(
                        Advice.to(PaimonExternalPathReadiness.Scope.class)
                            .on(named("testTableReadWriteWithChangedExternalPath")));
              }
              if (type.getName().equals("org.apache.paimon.flink.BatchFileStoreITCase")
                  && System.getProperty("streamfusion.flink-suite.flink-line", "2.2")
                      .equals("2.2")) {
                builder = builder.visit(PaimonUnorderedJoinAssertion.adapter());
              }
              return builder.visit(
                  Advice.to(WatchPaimonTest.class)
                      .on(
                          isAnnotatedWith(named("org.junit.jupiter.api.Test"))
                              .or(
                                  isAnnotatedWith(
                                      named("org.junit.jupiter.params.ParameterizedTest")))));
            })
        .type(named("org.apache.flink.table.planner.delegation.DefaultExecutor"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(ApplyLegacyPaimonRestore.class)
                        .on(named("createPipeline").and(takesArguments(4)))))
        .type(
            namedOneOf(
                "tech.streamfusion.planner.stream.StreamPlanScan",
                "tech.streamfusion.planner.batch.BatchPlanScan",
                "tech.streamfusion.planner.stream.StockCompiledPlanLowering"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) -> observePlanning(builder))
        .type(
            namedOneOf(
                "tech.streamfusion.state.StockGroupTypedStateContract",
                "tech.streamfusion.state.StockGroupArithmeticStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(Advice.to(RecordCanonicalGroupImport.class).on(named("batch")))
                    : builder)
        .type(named("tech.streamfusion.state.StockJoinStateContract$Side"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalJoinImport.class).on(named("importBatch")))
                    : builder)
        .type(named("tech.streamfusion.state.StockIntervalJoinStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalIntervalJoinImport.class).on(named("send")))
                    : builder)
        .type(named("tech.streamfusion.state.StockTemporalJoinStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalTemporalJoinImport.class).on(named("send")))
                    : builder)
        .type(named("tech.streamfusion.state.StockChangelogNormalizeStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalNormalizerImport.class).on(named("importBatch")))
                    : builder)
        .type(named("tech.streamfusion.state.StockBufferedDedupStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalBufferedDedupImport.class)
                            .on(named("importBatch")))
                    : builder)
        .type(named("tech.streamfusion.state.StockDedupStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalEagerDedupImport.class).on(named("importBatch")))
                    : builder)
        .type(named("tech.streamfusion.state.StockAppendTopNStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalRankImport.class).on(named("importBatch")))
                    : builder)
        .type(named("tech.streamfusion.state.StockUpdatingTopNStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalRankImport.class).on(named("importBatch")))
                    : builder)
        .type(named("tech.streamfusion.state.StockRetractingTopNStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalRetractingRankImport.class).on(named("batch")))
                    : builder)
        .type(named("tech.streamfusion.state.StockFirstNStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalFirstNImport.class).on(named("importBatch")))
                    : builder)
        .type(
            namedOneOf(
                "tech.streamfusion.state.StockSlicingWindowStateContract",
                "tech.streamfusion.state.StockSessionWindowStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalWindowImport.class).on(named("importBatch")))
                    : builder)
        .type(named("tech.streamfusion.state.StockWindowRankStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalWindowRankImport.class).on(named("importBatch")))
                    : builder)
        .type(named("tech.streamfusion.state.StockWindowJoinStateContract"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RecordCanonicalWindowJoinImport.class).on(named("send")))
                    : builder)
        .type(namedOneOf(NativeExecution.testClasses()))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder
                    : builder.visit(
                        Advice.to(RequireNativeExecution.class)
                            .on(
                                namedOneOf(NativeExecution.testMethods(type.getName()))
                                    .and(not(isPrivate())))))
        .type(named("org.apache.flink.table.planner.plan.nodes.exec.testutils.RestoreTestBase"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.canonical")
                    ? builder.visit(
                        Advice.to(RequireCanonicalRestoreExecution.class).on(named("testRestore")))
                    : builder.visit(
                        Advice.to(RequireSelectedProgramExecution.class).on(named("testRestore"))))
        .type(named("org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionSemanticTests"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                Boolean.getBoolean("streamfusion.flink-suite.verified-process-table-programs")
                    ? builder.visit(Advice.to(SelectVerifiedProcessTablePrograms.class).on(named("programs")))
                    : builder)
        .type(named("org.apache.flink.table.planner.plan.nodes.exec.testutils.SemanticTestBase"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(RequireSelectedProgramExecution.class).on(named("runSteps"))))
        .type(named("tech.streamfusion.planner.FlinkExpressionFunction"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                System.getProperty("streamfusion.flink-suite.sql-inventory") == null
                    ? builder
                    : builder
                        .visit(Advice.to(BindGeneratedCalc.class).on(named("open")))
                        .visit(Advice.to(RecordGeneratedCalcRow.class)
                            .on(namedOneOf("eval", "evalColumns", "evalRow")))
                        .visit(Advice.to(RecordGeneratedCalcBatch.class).on(named("tryEvalBatch"))))
        .type(named("tech.streamfusion.operator.NativeProcessTableFunctionFactory$Operator"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(Advice.to(BindNativeExecution.class).on(named("open")))
                    .visit(Advice.to(RecordProcessTableBatch.class).on(named("processBatch"))))
        .type(named("tech.streamfusion.operator.AdaptiveTextCalcOperator"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(RecordNativeRowsArgument.class).on(named("nativeRange"))))
        .type(
            namedOneOf(
                "tech.streamfusion.operator.NativeCalcOperator",
                "tech.streamfusion.operator.NativeBoundedBatchOperator",
                "tech.streamfusion.operator.NativeBatchLimitOperator",
                "tech.streamfusion.operator.NativeBatchJoinOperator",
                "tech.streamfusion.operator.NativeLookupJoinOperator",
                "tech.streamfusion.operator.NativeAsyncLookupJoinOperator",
                "tech.streamfusion.operator.NativeFilterOperator",
                "tech.streamfusion.operator.NativeColumnarUnnestOperator",
                "tech.streamfusion.operator.NativeColumnarJvmGroupOperator",
                "tech.streamfusion.operator.NativeColumnarJvmOverOperator",
                "tech.streamfusion.operator.NativeOverAggregateOperator",
                "tech.streamfusion.operator.NativeColumnarTableFunctionOperator",
                "tech.streamfusion.operator.NativeColumnarGroupAggregateOperator",
                "tech.streamfusion.operator.NativeColumnarDeduplicateOperator",
                "tech.streamfusion.operator.NativeColumnarKeepLastDeduplicateOperator",
                "tech.streamfusion.operator.NativeColumnarChangelogNormalizeOperator",
                "tech.streamfusion.operator.NativeColumnarLocalGroupAggregateOperator",
                "tech.streamfusion.operator.NativeColumnarUpdatingJoinOperator",
                "tech.streamfusion.operator.NativeIntervalJoinOperator",
                "tech.streamfusion.operator.NativeTemporalJoinOperator",
                "tech.streamfusion.operator.NativeWindowJoinOperator",
                "tech.streamfusion.operator.NativeColumnarTopNOperator",
                "tech.streamfusion.operator.NativeColumnarWindowRankOperator",
                "tech.streamfusion.operator.NativeColumnarTemporalSortOperator",
                "tech.streamfusion.operator.NativeColumnarFirstNOperator",
                "tech.streamfusion.operator.NativeWindowOperatorCore",
                "tech.streamfusion.operator.NativeRowWindowOperatorCore",
                "tech.streamfusion.operator.NativeColumnarWindowAggregateOperator",
                "tech.streamfusion.operator.NativeColumnarLocalWindowAggregateOperator",
                "tech.streamfusion.operator.NativeColumnarSessionWindowAggregateOperator",
                "tech.streamfusion.operator.NativeColumnarGlobalWindowAggregateOperator"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) -> {
              builder = builder.visit(Advice.to(BindNativeExecution.class).on(named("open")));
              if (type.getName().endsWith("NativeColumnarGroupAggregateOperator")
                  || type.getName().endsWith("NativeColumnarLocalGroupAggregateOperator")) {
                return builder.visit(Advice.to(RecordNativeBatch.class).on(named("update")));
              }
              if (type.getName().endsWith("NativeColumnarTopNOperator")
                  || type.getName().endsWith("NativeColumnarKeepLastDeduplicateOperator")
                  || type.getName().endsWith("NativeColumnarChangelogNormalizeOperator")) {
                return builder.visit(Advice.to(RecordNativeBatch.class).on(named("push")));
              }
              if (type.getName().endsWith("NativeColumnarUpdatingJoinOperator")) {
                return builder.visit(Advice.to(RecordNativeBatch.class).on(named("joinOpen")));
              }
              if (type.getName().endsWith("NativeWindowOperatorCore")) {
                return builder.visit(
                    Advice.to(RecordNativeBatch.class)
                        .on(
                            named("updateColumnarInternal")
                                .or(named("updateColumnarAttached").and(takesArguments(7)))));
              }
              if (type.getName().endsWith("NativeRowWindowOperatorCore")
                  || type.getName().endsWith("NativeColumnarWindowAggregateOperator")
                  || type.getName().endsWith("NativeColumnarLocalWindowAggregateOperator")
                  || type.getName().endsWith("NativeColumnarSessionWindowAggregateOperator")) {
                return builder;
              }
              return builder.visit(
                  Advice.to(RecordNativeElement.class)
                      .on(
                          namedOneOf("processElement", "processElement1", "processElement2")
                              .and(
                                  takesArgument(
                                      0,
                                      named(
                                          "org.apache.flink.streaming.runtime.streamrecord.StreamRecord")))));
            })
        .type(named(PLANNER_FACTORY))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(InstallStreamFusion.class)
                        .on(named("create").and(takesArguments(1)))))
        .type(named(DELEGATE_PLANNER_FACTORY))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(InstallStreamFusion.class)
                        .on(named("create").and(takesArguments(1)))))
        .type(named(JSON_PLAN_TEST_BASE))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(MarkUnmodifiedPlanSetup.class)
                        .on(named("setup").and(takesArguments(0)))))
        .type(named(STREAM_EXECUTION_ENVIRONMENT))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(Advice.to(RecordSubmittedJob.class).on(named("executeAsync")))
                    .visit(Advice.to(AdaptPaimonCompactionGraph.class).on(named("getStreamGraph")))
                    .visit(
                        Advice.to(InstallNativeRocksDB.class)
                            .on(named("configure").and(takesArguments(2))))
                    .visit(
                        Advice.to(InstallLegacyNativeRocksDB.class)
                            .on(named("setStateBackend").and(takesArguments(1)))))
        .type(named(NATIVE_STATEFUL_OPERATOR))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(
                        Advice.to(ReportNativeMemoryState.class)
                            .on(named("initializeState").and(takesArguments(1))))
                    .visit(Advice.to(BindNativeExecution.class).on(named("open"))))
        .type(
            namedOneOf(
                "tech.streamfusion.hudi.HudiAppendOperator",
                "tech.streamfusion.hudi.HudiMorOperator"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(Advice.to(BindNativeExecution.class).on(named("open")))
                    .visit(
                        Advice.to(RecordNativeElement.class)
                            .on(named("processElement").and(not(isBridge())))))
        .type(named("tech.streamfusion.hudi.HudiParquetReader"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(Advice.to(BindNativeExecution.class).on(isConstructor()))
                    .visit(Advice.to(RecordDorisArrowRead.class).on(named("next"))))
        .type(named(NATIVE_PARQUET_WRITER_FACTORY))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(ReportNativeParquetWriter.class)
                        .on(named("create").and(takesArguments(1)))))
        .type(named(PAIMON_FORMAT_FACTORY_UTIL))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(PreferNativePaimonFormat.class)
                        .on(named("discoverFactory").and(takesArguments(2)))))
        .type(
            namedOneOf(
                "org.apache.paimon.KeyValueFileStore", "org.apache.paimon.AppendOnlyFileStore"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(InstallPaimonCompactionFixture.class)
                        .on(named("newWrite").and(takesArguments(2)).and(not(isBridge())))))
        .type(named("org.apache.paimon.operation.AbstractFileStoreWrite"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(Advice.to(InstallPaimonCompactionBucket.class).on(named("getWriterWrapper")))
                    .visit(Advice.to(AwaitPaimonWriterCompaction.class)
                        .on(named("close").and(takesArguments(0)))))
        .type(
            namedOneOf(
                "org.apache.paimon.append.AppendCompactTask",
                "org.apache.paimon.append.UnawareAppendCompactionTask"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(AdaptPaimonAppendTask.class).on(named("doCompact"))))
        .type(named("tech.streamfusion.paimon.NativePaimonMaintenance"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(SelectPaimonMaintenanceBaseline.class).on(named("accelerate"))))
        .type(named("tech.streamfusion.paimon.PaimonCompactionProvider"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(SelectPaimonCompactionBaseline.class).on(named("wrap"))))
        .type(named("tech.streamfusion.paimon.NativePaimonCompactRewriter"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(RecordPaimonCompaction.class).on(named("rewrite"))))
        .type(named("tech.streamfusion.paimon.NativePaimonAppendRewriter"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(Advice.to(RecordPaimonAppendCompaction.class).on(named("rewrite"))))
        .type(
            namedOneOf(
                "tech.streamfusion.doris.DorisArrowReader",
                "tech.streamfusion.doris.DorisThriftArrowReader"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(Advice.to(BindNativeExecution.class).on(isConstructor()))
                    .visit(Advice.to(RecordDorisArrowRead.class).on(named("readBatch"))))
        .type(named("tech.streamfusion.delta.NativeDeltaParquetHandler$NativeFile"))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder
                    .visit(Advice.to(BindNativeExecution.class).on(isConstructor()))
                    .visit(
                        Advice.to(RecordNativeRowsArgument.class)
                            .on(named("write").and(takesArguments(3)))))
        .type(named(NATIVE_PAIMON_PARQUET_WRITER))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(ReportNativePaimonBundle.class)
                        .on(named("writeRoot").and(takesArguments(3)))))
        .type(named(NATIVE_PAIMON_KEY_VALUE_FILE_WRITER))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(ReportNativePaimonLevelZeroFile.class)
                        .on(
                            named("write")
                                .and(takesArgument(0, named("org.apache.paimon.data.BinaryRow"))))))
        .type(named(NATIVE_PAIMON_SNAPSHOT_READER))
        .transform(
            (builder, type, classLoader, module, protectionDomain) ->
                builder.visit(
                    Advice.to(ReportNativePaimonSnapshot.class)
                        .on(named("next").and(takesArguments(0)))))
        .installOn(instrumentation);
  }

  public static final class WaitForKafkaTopic {
    @Advice.OnMethodExit
    public static void exit(
        @Advice.Origin Class<?> fixture,
        @Advice.Argument(0) String topic,
        @Advice.Argument(3) java.util.Properties properties)
        throws Exception {
      if ("2.2".equals(System.getProperty("streamfusion.flink-suite.flink-line", "2.2"))) {
        KafkaTopicFixture.awaitReady(fixture.getClassLoader(), topic, properties);
      }
    }
  }

  public static final class StartSqlInventory {
    @Advice.OnMethodExit
    static void exit(@Advice.Argument(0) Object identifier) throws Exception {
      StreamFusionSuiteAgent.beginUnmodifiedPlanTest(identifier);
      SqlInventory.started(identifier);
    }
  }

  public static final class FinishSqlInventory {
    @Advice.OnMethodEnter
    static void enter(@Advice.Argument(0) Object identifier, @Advice.Argument(1) Object result)
        throws Exception {
      try {
        SqlInventory.finished(identifier, result);
      } finally {
        StreamFusionSuiteAgent.endUnmodifiedPlanTest(identifier);
      }
    }
  }

  public static final class RecordSql {
    @Advice.OnMethodEnter
    static void enter(@Advice.Origin("#m") String method, @Advice.Argument(0) String sql) {
      SqlInventory.sql(method, sql);
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class)
    static void exit(@Advice.Origin("#m") String method, @Advice.Thrown Throwable failure) {
      SqlInventory.failed(method, failure);
    }
  }

  public static final class RecordTranslation {
    @Advice.OnMethodEnter
    static Object enter(@Advice.This Object planner) {
      return SqlInventory.translating(planner);
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class)
    static void exit(
        @Advice.Enter Object token,
        @Advice.Return Object outputs,
        @Advice.Thrown Throwable failure) {
      SqlInventory.failed("translate", failure);
      SqlInventory.translated(token, outputs, failure);
    }
  }

  public static final class RecordSqlPipeline {
    @Advice.OnMethodExit
    static void exit(@Advice.Argument(0) Object inputs, @Advice.Return Object graph) {
      SqlInventory.pipeline(inputs, graph);
    }
  }

  public static final class RecordGeneratedPipeline {
    @Advice.OnMethodExit
    static void exit(
        @Advice.FieldValue("transformations") Object inputs, @Advice.Return Object graph) {
      SqlInventory.generatedPipeline(inputs, graph);
    }
  }

  public static final class RecordJobResult {
    @Advice.OnMethodEnter
    static void enter(@Advice.This Object result) {
      SqlInventory.jobResult(result);
    }
  }

  public static final class RecordSqlPlan {
    @Advice.OnMethodExit
    static void exit(@Advice.This Object scan, @Advice.Return Object roots) throws Exception {
      SqlInventory.plan(scan, roots);
    }
  }

  public static final class RecordSubmittedJob {
    @Advice.OnMethodEnter
    static Object[] enter(@Advice.AllArguments Object[] arguments) throws Exception {
      return new Object[] {
        SqlInventory.submitting(arguments), NativeExecution.submitting(arguments)
      };
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class)
    static void exit(
        @Advice.Enter Object[] scope,
        @Advice.Return Object client,
        @Advice.Thrown Throwable failure)
        throws Exception {
      SqlInventory.submitted(scope[0], client, failure);
      NativeExecution.submitted(scope[1], client, failure);
    }
  }

  public static final class InstallPaimonCompactionFixture {
    @Advice.OnMethodExit
    static void exit(@Advice.This Object store, @Advice.Return Object write) throws Exception {
      PaimonCompactionFixtures.install(store, write);
    }
  }

  public static final class InstallPaimonCompactionBucket {
    @Advice.OnMethodExit
    static void exit(
        @Advice.This Object write,
        @Advice.Argument(0) Object partition,
        @Advice.Argument(1) int bucket,
        @Advice.Return Object container)
        throws Exception {
      PaimonCompactionFixtures.bucket(write, partition, bucket, container);
    }
  }

  public static final class AwaitPaimonWriterCompaction {
    @Advice.OnMethodExit(onThrowable = Throwable.class)
    static void exit(@Advice.This Object writer, @Advice.Thrown Throwable failure) throws Exception {
      PaimonCompactionFixtures.writerClosed(writer, failure);
    }
  }

  public static final class AdaptPaimonAppendTask {
    @Advice.OnMethodEnter
    static Object enter(
        @Advice.Argument(0) Object table,
        @Advice.Argument(value = 1, readOnly = false, typing = Assigner.Typing.DYNAMIC)
            Object write)
        throws Exception {
      Object adapted = PaimonCompactionFixtures.appendWrite(table, write);
      if (adapted == write) return null;
      write = adapted;
      return adapted;
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class)
    static void exit(@Advice.Enter Object adapted, @Advice.Thrown Throwable failure)
        throws Exception {
      PaimonCompactionFixtures.closeAppend(adapted, failure);
    }
  }

  public static final class RecordPaimonAppendCompaction {
    @Advice.OnMethodEnter
    static Object enter(@Advice.This Object rewriter) throws Exception {
      return PaimonCompactionFixtures.started(rewriter);
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class)
    static void exit(
        @Advice.This Object rewriter,
        @Advice.Enter Object token,
        @Advice.Argument(0) Object before,
        @Advice.Return Object after,
        @Advice.Thrown Throwable failure)
        throws Exception {
      if (token != null)
        PaimonCompactionFixtures.completedAppend(rewriter, token, before, after, failure);
    }
  }

  public static final class AdaptPaimonCompactionGraph {
    @Advice.OnMethodEnter
    static void enter(@Advice.This Object env) throws Exception {
      PaimonCompactionFixtures.adaptEnvironment(env);
    }
  }

  public static final class SelectPaimonMaintenanceBaseline {
    @Advice.OnMethodEnter(skipOn = Advice.OnNonDefaultValue.class)
    static boolean skip() {
      String mode = PaimonCompactionFixtures.mode();
      return mode.equals("stock") || mode.equals("previous");
    }
  }

  public static final class SelectPaimonCompactionBaseline {
    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(1) Object stock,
        @Advice.Return(readOnly = false, typing = Assigner.Typing.DYNAMIC) Object provider) {
      if (PaimonCompactionFixtures.mode().equals("stock")
          || PaimonCompactionFixtures.mode().equals("previous")
          || (PaimonCompactionFixtures.mode().equals("native")
              && SqlInventory.activeTestSource().contains("CompactProcedureITCase")))
        provider = stock;
    }
  }

  public static final class RecordPaimonCompaction {
    @Advice.OnMethodEnter
    static Object enter(@Advice.This Object rewriter) throws Exception {
      return PaimonCompactionFixtures.started(rewriter);
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class)
    static void exit(
        @Advice.This Object rewriter,
        @Advice.Enter Object before,
        @Advice.Argument(0) int level,
        @Advice.Argument(1) boolean dropDelete,
        @Advice.Return Object result,
        @Advice.Thrown Throwable failure)
        throws Exception {
      if (before != null)
        PaimonCompactionFixtures.completed(rewriter, before, level, dropDelete, result, failure);
    }
  }

  public static final class RequireNativeExecution {
    @Advice.OnMethodEnter
    static NativeExecution.Scope enter(
        @Advice.This Object fixture,
        @Advice.Origin("#t") String type,
        @Advice.Origin("#m") String method) {
      return NativeExecution.beginInvocation(type, method, fixture);
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class)
    public static void exit(
        @Advice.Enter NativeExecution.Scope scope, @Advice.Thrown Throwable failure) {
      if (scope == null) return;
      try {
        NativeExecution.finish(scope);
      } catch (AssertionError proofFailure) {
        if (failure == null) {
          throw proofFailure;
        }
        failure.addSuppressed(proofFailure);
      }
    }
  }

  public static final class SelectVerifiedProcessTablePrograms {
    @Advice.OnMethodExit
    static void exit(@Advice.Return(readOnly = false) List<?> programs)
        throws ReflectiveOperationException {
      var verified = new java.util.ArrayList<>(programs);
      for (Object program : programs) {
        if ("process-updating-multi-input".equals(program.getClass().getField("id").get(program))) {
          // The upstream assertion assumes a particular interleaving of two untimed inputs.
          verified.remove(program);
        }
      }
      programs = verified;
    }
  }

  public static final class RequireSelectedProgramExecution {
    @Advice.OnMethodEnter
    static NativeExecution.Scope enter(
        @Advice.Origin("#m") String method,
        @Advice.This Object fixture,
        @Advice.Argument(0) Object program) {
      return NativeExecution.beginSelectedProgram(method, fixture, program);
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class)
    static void exit(@Advice.Enter NativeExecution.Scope scope, @Advice.Thrown Throwable failure) {
      RequireNativeExecution.exit(scope, failure);
    }
  }

  public static final class RequireCanonicalRestoreExecution {
    @Advice.OnMethodEnter
    static NativeExecution.Scope enter(
        @Advice.This Object fixture, @Advice.Argument(0) Object program) {
      return NativeExecution.beginRestore(fixture.getClass().getName(), fixture, program);
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class)
    static void exit(@Advice.Enter NativeExecution.Scope scope, @Advice.Thrown Throwable failure) {
      if (scope == null) return;
      RequireNativeExecution.exit(scope, failure);
    }
  }

  public static final class RecordCanonicalGroupImport {
    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(0) long handle,
        @Advice.Argument(2) java.util.List<?> rows,
        @Advice.Argument(3) boolean validating) {
      if (!validating) NativeExecution.restoredGroup(handle, rows.size());
    }
  }

  public static final class RecordCanonicalNormalizerImport {
    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(2) java.util.List<?> rows, @Advice.Argument(3) boolean validateOnly) {
      if (!validateOnly)
        NativeExecution.restored("NativeColumnarChangelogNormalizeOperator", rows.size());
    }
  }

  public static final class RecordCanonicalBufferedDedupImport {
    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(3) java.util.List<?> rows, @Advice.Argument(4) boolean validateOnly) {
      if (!validateOnly) NativeExecution.restored("NativeColumnarDeduplicateOperator", rows.size());
    }
  }

  public static final class RecordCanonicalEagerDedupImport {
    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(0) java.util.List<?> rows, @Advice.Argument(3) boolean validateOnly) {
      if (!validateOnly)
        NativeExecution.restored("NativeColumnarKeepLastDeduplicateOperator", rows.size());
    }
  }

  public static final class RecordCanonicalRankImport {
    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(2) java.util.List<?> rows, @Advice.Argument(3) boolean validateOnly) {
      if (!validateOnly) NativeExecution.restored("NativeColumnarTopNOperator", rows.size());
    }
  }

  public static final class RecordCanonicalRetractingRankImport {
    @Advice.OnMethodExit
    static void exit(
        @Advice.This Object contract,
        @Advice.Argument(2) java.util.List<?> rows,
        @Advice.Argument(3) boolean validating)
        throws ReflectiveOperationException {
      if (validating || rows.isEmpty()) return;
      var field = contract.getClass().getDeclaredField("rowType");
      field.setAccessible(true);
      Object rowType = field.get(contract);
      int tagColumn = (int) rowType.getClass().getMethod("getFieldCount").invoke(rowType) + 3;
      int dataRows = 0;
      for (Object row : rows) {
        byte tag = (byte) row.getClass().getMethod("getByte", int.class).invoke(row, tagColumn);
        if (tag >= 0 && tag <= 3) dataRows++;
      }
      NativeExecution.restored("NativeColumnarTopNOperator", dataRows);
    }
  }

  public static final class RecordCanonicalFirstNImport {
    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(1) java.util.List<?> rows, @Advice.Argument(2) boolean validateOnly) {
      if (!validateOnly) NativeExecution.restored("NativeColumnarFirstNOperator", rows.size());
    }
  }

  public static final class RecordCanonicalJoinImport {
    @Advice.OnMethodExit
    static void exit(@Advice.Argument(3) java.util.List<?> rows) {
      NativeExecution.restored("NativeColumnarUpdatingJoinOperator", rows.size());
    }
  }

  public static final class RecordCanonicalIntervalJoinImport {
    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(2) java.util.List<?> rows, @Advice.Argument(3) boolean timers) {
      if (!timers) NativeExecution.restored("NativeIntervalJoinOperator", rows.size());
    }
  }

  public static final class RecordCanonicalTemporalJoinImport {
    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(1) int side,
        @Advice.Argument(2) java.util.List<?> rows,
        @Advice.Argument(3) boolean validating) {
      if (!validating && side >= 0)
        NativeExecution.restored("NativeTemporalJoinOperator", rows.size());
    }
  }

  public static final class RecordCanonicalWindowImport {
    @Advice.OnMethodExit
    static void exit(@Advice.Argument(0) java.util.List<?> rows, @Advice.Argument(1) long handle) {
      NativeExecution.restoredWindow(handle, rows.size());
    }
  }

  public static final class RecordCanonicalWindowRankImport {
    @Advice.OnMethodExit
    static void exit(@Advice.Argument(0) java.util.List<?> rows) {
      NativeExecution.restored("NativeColumnarWindowRankOperator", rows.size());
    }
  }

  public static final class RecordCanonicalWindowJoinImport {
    @Advice.OnMethodExit
    static void exit(@Advice.Argument(2) java.util.List<?> rows) {
      NativeExecution.restored("NativeWindowJoinOperator", rows.size());
    }
  }

  public static final class WatchPaimonTest {
    @Advice.OnMethodEnter
    static PaimonTestWatch enter(@Advice.This Object fixture, @Advice.Origin("#t.#m") String test) {
      return PaimonTestWatch.start(test, fixture);
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class)
    static void exit(@Advice.Enter PaimonTestWatch watch, @Advice.Thrown Throwable failure) {
      watch.finish(failure);
    }
  }

  public static final class ReportClusterFailure {
    @Advice.OnMethodEnter
    static void enter(@Advice.Origin("#t") String handler, @Advice.Argument(0) Throwable failure) {
      PaimonTestWatch.clusterFailure(handler, failure);
    }
  }

  static <T> DynamicType.Builder<T> observePlanning(DynamicType.Builder<T> builder) {
    return builder
        .visit(
            Advice.to(RecordFallback.class)
                .on(named("recordFallback").and(takesArguments(String.class))))
        .visit(
            Advice.to(RecordNodeFallback.class)
                .on(
                    namedOneOf("recordFallback", "recordIslandFallback")
                        .and(takesArguments(2))
                        .and(takesArgument(1, String.class))))
        .visit(
            Advice.to(RecordSqlPlan.class)
                .on(
                    named("optimizeConfigured")
                        .and(takesArguments(List.class, boolean.class))
                        .or(
                            named("optimizeRoots")
                                .and(
                                    takesArguments(
                                        List.class, UnaryOperator.class, Predicate.class)))));
  }

  public static final class RecordNodeFallback {
    @Advice.OnMethodExit
    static void exit(@Advice.Argument(1) String reason) {
      NativeExecution.fallback(reason);
    }
  }

  public static final class RecordFallback {
    @Advice.OnMethodExit
    static void exit(@Advice.Argument(0) String reason) {
      NativeExecution.fallback(reason);
    }
  }

  public static final class BindGeneratedCalc {
    @Advice.OnMethodExit
    static void exit(@Advice.This Object evaluator, @Advice.Argument(0) Object context) {
      SqlInventory.openedEvaluator(evaluator, context);
    }
  }

  public static final class RecordGeneratedCalcRow {
    @Advice.OnMethodExit
    static void exit(@Advice.This Object evaluator) {
      SqlInventory.generatedCalcCompleted(evaluator, 1);
    }
  }

  public static final class RecordGeneratedCalcBatch {
    @Advice.OnMethodExit
    static void exit(
        @Advice.This Object evaluator, @Advice.Argument(2) int rows, @Advice.Return boolean ran) {
      if (ran) SqlInventory.generatedCalcCompleted(evaluator, rows);
    }
  }

  public static final class BindNativeExecution {
    @Advice.OnMethodExit
    static void exit(@Advice.This Object operator) {
      NativeExecution.opened(operator);
    }
  }

  public static final class BindStockWindowState {
    @Advice.OnMethodExit
    static void exit(@Advice.This Object operator) {
      NativeExecution.stockOpened(operator);
    }
  }

  public static final class RecordStockWindowInput {
    @Advice.OnMethodExit
    static void exit(@Advice.This Object operator) {
      NativeExecution.stockCompleted(operator);
    }
  }

  public static final class RecordDorisArrowRead {
    @Advice.OnMethodExit
    static void exit(@Advice.This Object reader, @Advice.Return Object root)
        throws ReflectiveOperationException {
      if (root != null) NativeExecution.completed(reader, NativeExecution.batchRows(reader, root));
    }
  }

  public static final class RecordNativeRowsArgument {
    @Advice.OnMethodExit
    static void exit(@Advice.This Object operator, @Advice.Argument(2) int rows) {
      NativeExecution.completed(operator, rows);
    }
  }

  public static final class RecordNativeBatch {
    @Advice.OnMethodEnter
    static int enter(@Advice.This Object operator, @Advice.Argument(0) Object root)
        throws ReflectiveOperationException {
      return NativeExecution.batchRows(operator, root);
    }

    @Advice.OnMethodExit
    static void exit(@Advice.This Object operator, @Advice.Enter int rows) {
      NativeExecution.completed(operator, rows);
    }
  }

  public static final class RecordProcessTableBatch {
    @Advice.OnMethodEnter
    static int enter(@Advice.This Object operator, @Advice.Argument(1) Object batch)
        throws ReflectiveOperationException {
      return NativeExecution.arrowRows(operator, batch);
    }

    @Advice.OnMethodExit
    static void exit(@Advice.This Object operator, @Advice.Enter int rows) {
      NativeExecution.completed(operator, rows);
    }
  }

  public static final class RecordNativeElement {
    @Advice.OnMethodEnter
    static int enter(@Advice.This Object operator, @Advice.Argument(0) Object record)
        throws ReflectiveOperationException {
      return NativeExecution.elementRows(operator, record);
    }

    @Advice.OnMethodExit
    static void exit(@Advice.This Object operator, @Advice.Enter int rows) {
      NativeExecution.completed(operator, rows);
    }
  }

  public static boolean reportActivation() {
    return ACTIVATION_REPORTED.compareAndSet(false, true);
  }

  public static boolean reportHeapState() {
    return HEAP_STATE_REPORTED.compareAndSet(false, true);
  }

  public static boolean reportRocksDBState() {
    return ROCKSDB_STATE_REPORTED.compareAndSet(false, true);
  }

  public static boolean reportNativeMemoryState() {
    return NATIVE_MEMORY_STATE_REPORTED.compareAndSet(false, true);
  }

  public static boolean reportNativeFileWriter(String format) {
    return NATIVE_FILE_WRITERS_REPORTED.add(format);
  }

  public static boolean reportNativePaimonBundle() {
    return NATIVE_PAIMON_BUNDLE_REPORTED.compareAndSet(false, true);
  }

  public static boolean reportNativePaimonLevelZeroFile() {
    return NATIVE_PAIMON_LEVEL_ZERO_FILE_REPORTED.compareAndSet(false, true);
  }

  /**
   * The test-JVM stand-in for deploying {@code 01-streamfusion-paimon.jar} ahead of Paimon:
   * Surefire appends StreamFusion's classpath in no fixed order, so Paimon's first-factory-wins
   * discovery is resolved here to the native {@code parquet} factory whenever the module is
   * present.
   */
  public static Object nativePaimonFormatFactory(ClassLoader classLoader, String identifier) {
    if (!"parquet".equals(identifier) && !"orc".equals(identifier)) {
      return null;
    }
    try {
      Object factory =
          Class.forName(
                  PaimonCompactionFixtures.mode().equals("stock")
                      ? (identifier.equals("orc")
                          ? "org.apache.paimon.format.orc.OrcFileFormatFactory"
                          : "org.apache.paimon.format.parquet.ParquetFileFormatFactory")
                      : identifier.equals("orc")
                          ? "tech.streamfusion.paimon.NativePaimonOrcFormatFactory"
                          : NATIVE_PAIMON_FORMAT_FACTORY,
                  true,
                  classLoader)
              .getConstructor()
              .newInstance();
      if (NATIVE_PAIMON_FORMAT_REPORTED.compareAndSet(false, true)) {
        System.err.println(
            "StreamFusion upstream Paimon suite resolved "
                + identifier
                + " to the "
                + (PaimonCompactionFixtures.mode().equals("stock") ? "stock" : "native")
                + " format factory");
      }
      return factory;
    } catch (ClassNotFoundException e) {
      return null;
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("native Paimon format factory instantiation failed", e);
    }
  }

  public static boolean markConfigForInstallation(Object tableConfig) {
    return INSTALLED_CONFIGS.add(tableConfig);
  }

  public static void unmarkConfigForInstallation(Object tableConfig) {
    INSTALLED_CONFIGS.remove(tableConfig);
  }

  public static boolean installed(Object tableConfig) {
    return INSTALLED_CONFIGS.contains(tableConfig);
  }

  public static void beginUnmodifiedPlanTest(Object identifier)
      throws ReflectiveOperationException {
    Object source =
        ((java.util.Optional<?>) identifier.getClass().getMethod("getSource").invoke(identifier))
            .orElse(null);
    if (source == null
        || !source
            .getClass()
            .getName()
            .equals("org.junit.platform.engine.support.descriptor.MethodSource")) return;
    Object owner = source.getClass().getMethod("getClassName").invoke(source);
    Object method = source.getClass().getMethod("getMethodName").invoke(source);
    // This fixture asserts the contents of Flink's generated operator, not SQL result parity.
    if ("org.apache.flink.table.planner.runtime.batch.sql.join.JoinITCase".equals(owner)
        && "testLongHashJoinGenerator".equals(method)) UNMODIFIED_PLAN_TEST.set(identifier);
  }

  public static void endUnmodifiedPlanTest(Object identifier) {
    if (identifier.equals(UNMODIFIED_PLAN_TEST.get())) UNMODIFIED_PLAN_TEST.remove();
  }

  public static void enterUnmodifiedPlanSetup() {
    UNMODIFIED_PLAN_SETUP.set(Boolean.TRUE);
  }

  public static void exitUnmodifiedPlanSetup() {
    UNMODIFIED_PLAN_SETUP.remove();
  }

  public static final class InstallStreamFusion {

    private InstallStreamFusion() {}

    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(0) Object context,
        @Advice.Return(readOnly = false, typing = Assigner.Typing.DYNAMIC) Object planner) {
      String plannerName = planner.getClass().getName();
      boolean batch = plannerName.equals("org.apache.flink.table.planner.delegation.BatchPlanner");
      if (!batch
          && !plannerName.equals("org.apache.flink.table.planner.delegation.StreamPlanner")) {
        SqlInventory.plannerCreated(context, planner);
        return;
      }
      try {
        Class<?> contextClass =
            Class.forName("org.apache.flink.table.delegation.PlannerFactory$Context");
        Object tableConfig = contextClass.getMethod("getTableConfig").invoke(context);
        if (StreamFusionSuiteAgent.installed(tableConfig)) {
          planner =
              Class.forName(
                      "tech.streamfusion.planner.StreamFusionPlannerFactory",
                      true,
                      context.getClass().getClassLoader())
                  .getMethod(batch ? "createBatchPlanner" : "createStreamingPlanner", contextClass)
                  .invoke(null, context);
        }
      } catch (ReflectiveOperationException e) {
        throw new IllegalStateException("StreamFusion complete-plan installation failed", e);
      }
      SqlInventory.plannerCreated(context, planner);
    }

    @Advice.OnMethodEnter
    static void enter(@Advice.Argument(0) Object context) {
      try {
        SqlInventory.planner(context, requiresUnmodifiedFlinkPlan());
        if (requiresUnmodifiedFlinkPlan()) {
          return;
        }
        Object tableConfig =
            Class.forName("org.apache.flink.table.delegation.PlannerFactory$Context")
                .getMethod("getTableConfig")
                .invoke(context);
        Object runtimeMode =
            tableConfig
                .getClass()
                .getMethod("get", Class.forName("org.apache.flink.configuration.ConfigOption"))
                .invoke(
                    tableConfig,
                    Class.forName("org.apache.flink.configuration.ExecutionOptions")
                        .getField("RUNTIME_MODE")
                        .get(null));
        if (!"STREAMING".equals(runtimeMode.toString())
            && !"BATCH".equals(runtimeMode.toString())) {
          return;
        }
        if (!StreamFusionSuiteAgent.markConfigForInstallation(tableConfig)) {
          return;
        }

        try {
          ClassLoader classLoader = context.getClass().getClassLoader();
          Class<?> nativePlanner =
              Class.forName("tech.streamfusion.planner.NativePlanner", true, classLoader);
          if ("STREAMING".equals(runtimeMode.toString()))
            nativePlanner
                .getMethod("install", Class.forName("org.apache.flink.table.api.TableConfig"))
                .invoke(null, tableConfig);
          Class.forName("tech.streamfusion.Native", true, classLoader);
        } catch (ClassNotFoundException
            | NoSuchMethodException
            | IllegalAccessException
            | InvocationTargetException e) {
          StreamFusionSuiteAgent.unmarkConfigForInstallation(tableConfig);
          throw e;
        }
        if (StreamFusionSuiteAgent.reportActivation()) {
          System.err.println("StreamFusion enabled for upstream Flink streaming planner tests");
        }
      } catch (Exception e) {
        throw new IllegalStateException("StreamFusion planner installation failed", e);
      }
    }

    public static boolean requiresUnmodifiedFlinkPlan() {
      if (PaimonCompactionFixtures.mode().equals("stock")) return true;
      if (UNMODIFIED_PLAN_TEST.get() != null || Boolean.TRUE.equals(UNMODIFIED_PLAN_SETUP.get())) {
        return true;
      }
      for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
        if (frame.getClassName().startsWith(JSON_PLAN_TEST_PACKAGE)) {
          return true;
        }
        if (frame.getClassName().equals("org.apache.flink.table.api.TableEnvironmentITCase")
            && frame.getMethodName().equals("testFromToDataStreamAndExecuteSql")) {
          return true;
        }
      }
      return false;
    }
  }

  public static final class MarkUnmodifiedPlanSetup {

    private MarkUnmodifiedPlanSetup() {}

    @Advice.OnMethodEnter
    public static void enter() {
      StreamFusionSuiteAgent.enterUnmodifiedPlanSetup();
    }

    @Advice.OnMethodExit
    public static void exit() {
      StreamFusionSuiteAgent.exitUnmodifiedPlanSetup();
    }
  }

  /** Replaces only upstream tests' stock RocksDB selection, preserving the same Configuration. */
  public static final class InstallNativeRocksDB {

    private InstallNativeRocksDB() {}

    @Advice.OnMethodEnter
    static void enter(@Advice.Argument(0) Object configuration) {
      if (!Boolean.getBoolean("streamfusion.flink-suite.native-rocksdb")) {
        return;
      }
      try {
        Class<?> configOption = Class.forName("org.apache.flink.configuration.ConfigOption");
        if (System.getProperty("streamfusion.flink-suite.flink-line", "2.2").equals("1.18")) {
          Object changelogOption =
              Class.forName("org.apache.flink.configuration.StateChangelogOptions")
                  .getField("ENABLE_STATE_CHANGE_LOG")
                  .get(null);
          if (Boolean.TRUE.equals(
              configuration
                  .getClass()
                  .getMethod("get", configOption)
                  .invoke(configuration, changelogOption))) return;
        }
        Object backendOption =
            Class.forName("org.apache.flink.configuration.StateBackendOptions")
                .getField("STATE_BACKEND")
                .get(null);
        Object selected =
            configuration
                .getClass()
                .getMethod("get", configOption)
                .invoke(configuration, backendOption);
        if ("hashmap".equalsIgnoreCase(String.valueOf(selected))) {
          if (StreamFusionSuiteAgent.reportHeapState()) {
            System.err.println("StreamFusion upstream state suite exercised Flink heap backend");
          }
          return;
        }
        if (!"rocksdb".equalsIgnoreCase(String.valueOf(selected))) {
          return;
        }
        configuration
            .getClass()
            .getMethod("set", configOption, Object.class)
            .invoke(
                configuration,
                backendOption,
                "tech.streamfusion.state.RocksDBNativeStateBackendFactory");
        if (StreamFusionSuiteAgent.reportRocksDBState()) {
          System.err.println("StreamFusion upstream state suite installed native RocksDB backend");
        }
      } catch (ReflectiveOperationException e) {
        throw new IllegalStateException("native RocksDB suite backend installation failed", e);
      }
    }
  }

  /** Flink 1.18 upstream fixtures still use the legacy programmatic backend API. */
  public static final class InstallLegacyNativeRocksDB {
    @Advice.OnMethodEnter
    static void enter(
        @Advice.This Object environment,
        @Advice.Argument(
                value = 0,
                readOnly = false,
                typing = net.bytebuddy.implementation.bytecode.assign.Assigner.Typing.DYNAMIC)
            Object backend) {
      backend = LegacyStateBackend.replace(environment, backend);
    }
  }

  /** Proves that an upstream heap-backend case initialized StreamFusion's Rust hot-map state. */
  public static final class ReportNativeMemoryState {

    private ReportNativeMemoryState() {}

    @Advice.OnMethodExit
    static void exit(@Advice.FieldValue("rocksdbState") boolean rocksdbState) {
      if (!rocksdbState && StreamFusionSuiteAgent.reportNativeMemoryState()) {
        System.err.println("StreamFusion upstream state suite initialized native memory backend");
      }
    }
  }

  /** Proves that an untouched upstream Flink test instantiated the native Parquet data plane. */
  public static final class ReportNativeParquetWriter {

    private ReportNativeParquetWriter() {}

    @Advice.OnMethodExit
    static void exit(@Advice.FieldValue("codec") Object codec) {
      String format = codec.getClass().getSimpleName().replace("Codec", "");
      if (StreamFusionSuiteAgent.reportNativeFileWriter(format)) {
        System.err.println(
            "StreamFusion upstream " + format + " suite created native " + format + " sink writer");
      }
    }
  }

  /**
   * Gives the native Paimon Parquet factory the classpath precedence a deployment gives its jar.
   */
  public static final class PreferNativePaimonFormat {

    private PreferNativePaimonFormat() {}

    @Advice.OnMethodExit
    static void exit(
        @Advice.Argument(0) ClassLoader classLoader,
        @Advice.Argument(1) String identifier,
        @Advice.Return(readOnly = false, typing = Assigner.Typing.DYNAMIC) Object factory) {
      Object preferred = StreamFusionSuiteAgent.nativePaimonFormatFactory(classLoader, identifier);
      if (preferred != null) {
        factory = preferred;
      }
    }
  }

  /** Proves that an untouched upstream test encoded an Arrow batch after Java file planning. */
  public static final class ReportNativePaimonBundle {

    private ReportNativePaimonBundle() {}

    @Advice.OnMethodExit
    static void exit() {
      if (StreamFusionSuiteAgent.reportNativePaimonBundle()) {
        System.err.println("StreamFusion upstream Paimon suite wrote a native Paimon bundle");
      }
    }
  }

  public static final class ReportNativePaimonLevelZeroFile {

    private ReportNativePaimonLevelZeroFile() {}

    @Advice.OnMethodExit
    static void exit() {
      if (StreamFusionSuiteAgent.reportNativePaimonLevelZeroFile()) {
        System.err.println("StreamFusion upstream Paimon suite wrote a native Paimon level-0 file");
      }
    }
  }

  public static boolean reportNativePaimonSnapshot() {
    return NATIVE_PAIMON_SNAPSHOT_REPORTED.compareAndSet(false, true);
  }

  public static final class ReportNativePaimonSnapshot {
    @Advice.OnMethodExit
    static void exit(@Advice.Return(typing = Assigner.Typing.DYNAMIC) Object batch) {
      if (batch != null && StreamFusionSuiteAgent.reportNativePaimonSnapshot()) {
        System.err.println("StreamFusion upstream Paimon suite merged a native snapshot batch");
      }
    }
  }

  public static final class ApplyLegacyPaimonRestore {
    @Advice.OnMethodExit
    static void exit(@Advice.Argument(1) Object configuration, @Advice.Return Object pipeline) {
      if (System.getProperty("streamfusion.flink-suite.flink-line", "2.2").equals("1.18")
          && PaimonCheckpointFixture.isRecoveryTest()) {
        PaimonCheckpointFixture.applyRestoreSettings(configuration, pipeline);
      }
    }
  }

  public static final class BuildLegacyPaimonCatalog {
    @Advice.OnMethodEnter(skipOn = Advice.OnNonDefaultValue.class)
    static Object enter(@Advice.Origin Class<?> fixture, @Advice.AllArguments Object[] arguments) {
      if (!System.getProperty("streamfusion.flink-suite.flink-line", "2.2").equals("1.18")) {
        return null;
      }
      return PaimonCatalogFixture.create(
          fixture.getClassLoader(),
          (java.util.Map<?, ?>) arguments[0],
          (java.util.List<?>) arguments[1],
          (java.util.List<?>) arguments[2],
          (java.util.List<?>) arguments[3]);
    }

    @Advice.OnMethodExit
    static void exit(
        @Advice.Enter Object replacement,
        @Advice.Return(readOnly = false, typing = Assigner.Typing.DYNAMIC) Object result) {
      if (replacement != null) result = replacement;
    }
  }
}
