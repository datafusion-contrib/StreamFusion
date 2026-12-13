package tech.streamfusion.suite;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class NativeExecutionTest {
  private static final String CALC =
      "org.apache.flink.table.planner.runtime.stream.sql.CalcITCase#testLongProjectionList";
  private static final String WINDOW =
      "org.apache.flink.table.planner.runtime.stream.sql.WindowDistinctAggregateITCase#testHopWindow";
  private static final String FALLBACK =
      "org.apache.flink.table.planner.runtime.stream.table.OverAggregateITCase#testRowTimeBoundedDistinctPartitionedRangeOver";
  private static final String FALLBACK_REASON =
      "OVER: expected COUNT(*) or one supported argument per aggregate; direct AVG requires DECIMAL";

  @TempDir Path reports;

  @BeforeEach
  void configureReports() {
    System.setProperty("streamfusion.flink-suite.native-reports", reports.toString());
  }

  @Test
  void inheritedBatchMethodsKeepTheirConcreteJUnitIdentity() {
    String base = "org.apache.flink.table.planner.runtime.batch.sql.agg.AggregateITCaseBase";
    if (System.getProperty("streamfusion.flink-suite.flink-line", "2.2").equals("1.18")
        && Boolean.getBoolean("streamfusion.flink-suite.native-rocksdb")) {
      assertFalse(java.util.Arrays.asList(NativeExecution.testClasses()).contains(base));
      assertEquals(0, NativeExecution.testMethods(base).length);
      return;
    }
    assertTrue(java.util.Arrays.asList(NativeExecution.testClasses()).contains(base));
    for (String fixture : java.util.List.of("HashAggITCase", "SortAggITCase")) {
      String concrete = "org.apache.flink.table.planner.runtime.batch.sql.agg." + fixture;
      for (String method :
          java.util.List.of(
              "testAggWithoutGroups", "testAggregationWithoutGroupby", "testCountStar")) {
        assertTrue(java.util.Arrays.asList(NativeExecution.testMethods(base)).contains(method));
        assertEquals(
            concrete + "#" + method, NativeExecution.invocationTest(base, concrete, method));
      }
    }
    assertEquals(
        CALC,
        NativeExecution.invocationTest(
            CALC.split("#")[0], "UncontractedSubclass", "testLongProjectionList"));
    org.junit.jupiter.api.Assertions.assertNull(
        NativeExecution.invocationTest(base, "OtherFixture", "testCountStar"));
    org.junit.jupiter.api.Assertions.assertNull(
        NativeExecution.beginInvocation(base, "testCountStar", new Object()));
    StreamFusionSuiteAgent.RequireNativeExecution.exit(null, null);
  }

  @Test
  void requiresWorkInsteadOfOpeningAnOperator() {
    NativeExecution.Scope scope = begin(CALC);
    NativeExecution.opened(new NativeCalcOperator());
    assertThrows(AssertionError.class, () -> NativeExecution.finish(scope));
  }

  @Test
  void emptyBatchesAndOtherOperatorsDoNotSatisfyTheContract() {
    NativeExecution.Scope scope = begin(CALC);
    Object calc = new NativeCalcOperator();
    Object window = new NativeColumnarWindowAggregateOperator();
    NativeExecution.opened(calc);
    NativeExecution.opened(window);
    NativeExecution.completed(calc, 0);
    NativeExecution.completed(window, 10);
    assertThrows(AssertionError.class, () -> NativeExecution.finish(scope));
  }

  @Test
  void collectsTaskThreadWorkAndWritesEvidence() throws Exception {
    NativeExecution.Scope scope = begin(CALC);
    Object calc = new NativeCalcOperator();
    Thread task =
        new Thread(
            () -> {
              NativeExecution.opened(calc);
              NativeExecution.completed(calc, 3);
              NativeExecution.completed(calc, 4);
            });
    task.start();
    task.join();
    NativeExecution.finish(scope);
    try (var files = Files.list(reports)) {
      assertEquals(
          CALC + "\t*\tNativeCalcOperator=7\t\n",
          Files.readString(files.findFirst().orElseThrow()));
    }
  }

  @Test
  void cannotCreditLateWorkFromThePreviousInvocation() {
    Object oldOperator = new NativeCalcOperator();
    NativeExecution.Scope first = begin(CALC);
    NativeExecution.opened(oldOperator);
    NativeExecution.completed(oldOperator, 1);
    NativeExecution.finish(first);
    NativeExecution.Scope second = begin(CALC);
    NativeExecution.completed(oldOperator, 10);
    NativeExecution.completed(new NativeCalcOperator(), 10);
    assertThrows(AssertionError.class, () -> NativeExecution.finish(second));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void twoPhaseWindowsRequireBothHalves(boolean splitDistinct) {
    NativeExecution.Scope first = NativeExecution.begin(WINDOW, new WindowFixture(splitDistinct));
    Object local = new NativeColumnarLocalWindowAggregateOperator();
    NativeExecution.opened(local);
    NativeExecution.completed(local, 5);
    assertThrows(AssertionError.class, () -> NativeExecution.finish(first));
    NativeExecution.Scope second = NativeExecution.begin(WINDOW, new WindowFixture(splitDistinct));
    Object global = new NativeColumnarGlobalWindowAggregateOperator();
    NativeExecution.opened(local);
    NativeExecution.opened(global);
    NativeExecution.completed(local, 5);
    NativeExecution.completed(global, 2);
    NativeExecution.finish(second);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void splitDistinctCannotBeProvenByCalcOrSinglePhaseWork(boolean calcOnly) {
    NativeExecution.Scope scope = NativeExecution.begin(WINDOW, new WindowFixture(true));
    Object operator =
        calcOnly ? new NativeCalcOperator() : new NativeColumnarWindowAggregateOperator();
    NativeExecution.opened(operator);
    NativeExecution.completed(operator, 5);
    assertThrows(AssertionError.class, () -> NativeExecution.finish(scope));
  }

  @Test
  void alsoAcceptsSinglePhaseWindows() {
    NativeExecution.Scope scope = begin(WINDOW);
    Object window = new NativeColumnarWindowAggregateOperator();
    NativeExecution.opened(window);
    NativeExecution.completed(window, 5);
    NativeExecution.finish(scope);
  }

  @ParameterizedTest
  @ValueSource(strings = {"testTopNWithGroupByAndRetract", "testTopNWithVariableTopSize"})
  void groupedRankRequiresWorkFromBothAggregateAndTopN(String method) {
    String test = "org.apache.flink.table.planner.runtime.stream.sql.RankITCase#" + method;
    NativeExecution.Scope scope = begin(test);
    Object aggregate = new NativeColumnarGroupAggregateOperator();
    Object rank = new NativeColumnarTopNOperator();
    NativeExecution.opened(aggregate);
    NativeExecution.opened(rank);
    NativeExecution.completed(aggregate, 8);
    NativeExecution.Scope missingRank = scope;
    assertThrows(AssertionError.class, () -> NativeExecution.finish(missingRank));
    scope = begin(test);
    NativeExecution.opened(aggregate);
    NativeExecution.opened(rank);
    NativeExecution.completed(aggregate, 8);
    NativeExecution.completed(rank, 12);
    NativeExecution.finish(scope);
  }

  @Test
  void rejectsOverlappingInvocations() {
    NativeExecution.Scope scope = begin(CALC);
    assertThrows(AssertionError.class, () -> begin(WINDOW));
    assertThrows(AssertionError.class, () -> NativeExecution.finish(scope));
  }

  @Test
  void reportsAreRequiredEvenWhenNativeWorkSucceeded() {
    NativeExecution.Scope scope = begin(CALC);
    Object calc = new NativeCalcOperator();
    NativeExecution.opened(calc);
    NativeExecution.completed(calc, 1);
    System.clearProperty("streamfusion.flink-suite.native-reports");
    assertTrue(
        assertThrows(AssertionError.class, () -> NativeExecution.finish(scope))
            .getMessage()
            .contains("Missing streamfusion.flink-suite.native-reports"));
  }

  private static NativeExecution.Scope begin(String test) {
    return NativeExecution.begin(test, new WindowFixture(false));
  }

  private static class WindowFixture {
    private final String state = "HEAP";
    private final FakeScalaEnvironment env = new FakeScalaEnvironment(false);
    private final boolean splitDistinct;

    WindowFixture(boolean splitDistinct) {
      this.splitDistinct = splitDistinct;
    }
  }

  @Test
  void expectedFallbackRequiresItsSpecificReasonAndNoNativeWork() {
    NativeExecution.Scope scope = begin(FALLBACK);
    NativeExecution.fallback(FALLBACK_REASON);
    NativeExecution.finish(scope);
    scope = begin(FALLBACK);
    NativeExecution.fallback("different unsupported function");
    NativeExecution.Scope wrongReason = scope;
    assertThrows(AssertionError.class, () -> NativeExecution.finish(wrongReason));
    scope = begin(FALLBACK);
    NativeExecution.fallback(FALLBACK_REASON);
    Object window = new NativeColumnarWindowAggregateOperator();
    NativeExecution.opened(window);
    NativeExecution.completed(window, 1);
    NativeExecution.Scope unexpectedlyNative = scope;
    assertThrows(AssertionError.class, () -> NativeExecution.finish(unexpectedlyNative));
  }

  @ParameterizedTest
  @ValueSource(strings = {"legacy", "operator", "island"})
  void plannerAdviceRecordsBothTypedScopesAndLegacyStringReasons(String mode) throws Exception {
    Class<?> observed =
        StreamFusionSuiteAgent.observePlanning(
                new net.bytebuddy.ByteBuddy().redefine(FallbackPlanner.class))
            .make()
            .load(
                FallbackPlanner.class.getClassLoader(),
                net.bytebuddy.dynamic.loading.ClassLoadingStrategy.Default.CHILD_FIRST)
            .getLoaded();
    Object planner = observed.getConstructor().newInstance();
    NativeExecution.Scope scope = begin(FALLBACK);
    try {
      observed
          .getMethod("recordFallback", Object.class, int.class)
          .invoke(planner, new Object(), 7);
      if (mode.equals("legacy")) {
        observed.getMethod("recordFallback", String.class).invoke(planner, FALLBACK_REASON);
      } else {
        observed
            .getMethod(
                mode.equals("operator") ? "recordFallback" : "recordIslandFallback",
                Object.class,
                String.class)
            .invoke(planner, new Object(), FALLBACK_REASON);
      }
    } finally {
      NativeExecution.finish(scope);
    }
    assertEquals(2, observed.getField("calls").getInt(planner));
  }

  public static class FallbackPlanner {
    public int calls;

    public void recordFallback(String reason) {
      calls++;
    }

    public void recordFallback(Object node, String reason) {
      calls++;
    }

    public void recordFallback(Object node, int unrelated) {
      calls++;
    }

    public void recordIslandFallback(Object node, String reason) {
      calls++;
    }
  }

  @Test
  void aChangedUpstreamFixtureFailsInsteadOfSkippingItsContract() {
    assertThrows(AssertionError.class, () -> NativeExecution.begin(WINDOW, new Object()));
  }

  @Test
  void selectorsReadInheritedStateAndConjoinFixtureParameters() {
    class BackendFixture {
      private final String state = "HEAP";
    }
    class WindowBackendFixture extends BackendFixture {
      private final boolean splitDistinct = false;
    }
    Object fixture = new WindowBackendFixture();
    assertTrue(NativeExecution.matches("state=HEAP&splitDistinct=false", fixture));
    assertFalse(NativeExecution.matches("state=ROCKSDB&splitDistinct=false", fixture));
    assertFalse(NativeExecution.matches("state=HEAP&splitDistinct=true", fixture));
    assertThrows(AssertionError.class, () -> NativeExecution.matches("missing=true", fixture));
  }

  @Test
  void selectorsObserveTheFixturesActualRandomizedChangelogConfiguration() {
    class Fixture {
      private final FakeScalaEnvironment env;

      Fixture(boolean enabled) {
        env = new FakeScalaEnvironment(enabled);
      }
    }
    assertTrue(NativeExecution.matches("changelog=true", new Fixture(true)));
    assertFalse(NativeExecution.matches("changelog=false", new Fixture(true)));
    assertTrue(NativeExecution.matches("changelog=false", new Fixture(false)));
    assertThrows(
        AssertionError.class, () -> NativeExecution.matches("changelog=true", new Object()));
  }

  public static final class FakeScalaEnvironment {
    private final FakeJavaEnvironment javaEnvironment;

    FakeScalaEnvironment(boolean enabled) {
      javaEnvironment = new FakeJavaEnvironment(enabled);
    }

    public FakeJavaEnvironment getJavaEnv() {
      return javaEnvironment;
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void selectorsReadThePinnedMiniBatchModeInsteadOfItsDisplayName(boolean enabled) {
    class Fixture {
      private final FakeMiniBatchMode miniBatch = new FakeMiniBatchMode(enabled);
      private final boolean enableAsyncState = false;
    }
    var fixture = new Fixture();
    assertTrue(
        NativeExecution.matches("miniBatch=" + enabled + "&enableAsyncState=false", fixture));
    assertFalse(NativeExecution.matches("miniBatch=" + !enabled, fixture));
    assertThrows(
        AssertionError.class, () -> NativeExecution.matches("miniBatch=true", new Object()));
  }

  public static final class FakeMiniBatchMode {
    private final boolean enabled;

    FakeMiniBatchMode(boolean enabled) {
      this.enabled = enabled;
    }

    public boolean on() {
      return enabled;
    }

    @Override
    public String toString() {
      return "MiniBatch=" + (enabled ? "ON" : "OFF");
    }
  }

  @Test
  void collectRequiresItsOwnConsumedGroupWork() {
    class Fixture {
      private final FakeMiniBatchMode miniBatch = new FakeMiniBatchMode(false);
      private final boolean enableAsyncState = false;
      private final FakeScalaEnvironment env = new FakeScalaEnvironment(false);
    }
    String test =
        "org.apache.flink.table.planner.runtime.stream.sql.AggregateITCase#testUnboundedGroupByCollect";
    var first = NativeExecution.begin(test, new Fixture());
    Object calc = new NativeCalcOperator();
    NativeExecution.opened(calc);
    NativeExecution.completed(calc, 21);
    assertThrows(AssertionError.class, () -> NativeExecution.finish(first));
    var second = NativeExecution.begin(test, new Fixture());
    Object group = new NativeColumnarGroupAggregateOperator();
    NativeExecution.opened(group);
    NativeExecution.completed(group, 21);
    NativeExecution.finish(second);
  }

  @Test
  void overRequiresConsumedInputInItsOwnJvmFrame() {
    class Fixture {
      private final FakeScalaEnvironment env = new FakeScalaEnvironment(false);
    }
    for (String test :
        java.util.List.of(
            "org.apache.flink.table.planner.runtime.stream.table.OverAggregateITCase#testOverWindowWithConstant",
            "org.apache.flink.table.planner.runtime.stream.sql.OverAggregateITCase#testRowTimeUnBoundedPartitionedRangeOver",
            "org.apache.flink.table.planner.runtime.stream.sql.OverAggregateITCase#testRowTimeUnBoundedPartitionedRowsOver")) {
      var first = NativeExecution.begin(test, new Fixture());
      Object group = new NativeColumnarJvmGroupOperator();
      NativeExecution.opened(group);
      NativeExecution.completed(group, 12);
      assertThrows(AssertionError.class, () -> NativeExecution.finish(first));
      var second = NativeExecution.begin(test, new Fixture());
      Object over = new NativeColumnarJvmOverOperator();
      NativeExecution.opened(over);
      NativeExecution.completed(over, 12);
      NativeExecution.finish(second);
    }
  }

  public static final class FakeJavaEnvironment {
    private final boolean enabled;

    FakeJavaEnvironment(boolean enabled) {
      this.enabled = enabled;
    }

    public String isChangelogStateBackendEnabled() {
      return enabled ? "TRUE" : "FALSE";
    }
  }

  private static class NativeCalcOperator {}

  private static class NativeColumnarGroupAggregateOperator {}

  private static class NativeColumnarJvmGroupOperator {}

  private static class NativeColumnarJvmOverOperator {}

  private static class NativeColumnarTopNOperator {}

  private static class NativeColumnarWindowAggregateOperator {}

  private static class NativeColumnarLocalWindowAggregateOperator {}

  private static class NativeColumnarGlobalWindowAggregateOperator {}
}
