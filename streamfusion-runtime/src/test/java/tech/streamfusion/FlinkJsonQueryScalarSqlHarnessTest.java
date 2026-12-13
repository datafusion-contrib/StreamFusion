package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.planner.NativePlanner;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class FlinkJsonQueryScalarSqlHarnessTest {
  private final RecoveryExecutionMetrics metrics = new RecoveryExecutionMetrics();

  @AfterAll
  void closeCluster() {
    metrics.close();
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void definiteSelectionsPreserveSerializationAndSourceRepresentations(
      boolean nullable, boolean binary) throws Exception {
    for (String path : List.of("$", "$.a", "$.a[-1]", "$[\"a\"][0]", "$[\"?\"]",
        "$[\"[*,]\"]")) {
      verify(nullable, binary, "SELECT id,JSON_QUERY(s,'" + path + "') FROM src", true);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"WITHOUT ARRAY WRAPPER", "WITH CONDITIONAL ARRAY WRAPPER",
      "WITH UNCONDITIONAL ARRAY WRAPPER"})
  void wrappersAndEmptyErrorPoliciesPreserveStrictAndLaxResults(String wrapper) throws Exception {
    for (String mode : List.of("strict", "lax")) {
      for (String empty : List.of("NULL", "EMPTY ARRAY", "EMPTY OBJECT")) {
        for (String error : List.of("NULL", "EMPTY ARRAY", "EMPTY OBJECT")) {
          verify(true, false, "SELECT id,JSON_QUERY(s,'" + mode + " $.a' " + wrapper + " " + empty
              + " ON EMPTY " + error + " ON ERROR) FROM src", true);
        }
      }
    }
  }

  @Test
  void multipleReadersPreserveSharedParserState() throws Exception {
    verify(true, false,
        "SELECT id,JSON_QUERY(s,'$.a'),JSON_QUERY(s,'$') FROM src", true);
    verify(true, true,
        "SELECT id,JSON_QUERY(s,'$.a'),JSON_EXISTS(s,'$.a') FROM src", false);
  }

  @Test
  void filteredEmptyBatchesAndLiteralPathsDoNotEvaluateRejectedRows() throws Exception {
    verify(true, true, "SELECT id,JSON_QUERY(s,'$.a') FROM src WHERE id<0", true);
    verify(true, false, "SELECT id,JSON_QUERY(s,'  LaX $.a   ') FROM src WHERE MOD(id,2)=0", true);
  }

  @ParameterizedTest
  @ValueSource(strings = {"$.a[*]", "$.a[0,-1,1,0]", "$.a[2,0]", "$.a[1:]", "$.a[:-1]", "$.a[-2:3]"})
  void terminalSelectionsPreserveMatchesAndWrapperPolicies(String path) throws Exception {
    verify(true, false, "SELECT id,JSON_QUERY(s,'strict " + path
        + "' EMPTY OBJECT ON EMPTY EMPTY ARRAY ON ERROR),JSON_QUERY(s,'lax " + path
        + "' WITH UNCONDITIONAL ARRAY WRAPPER EMPTY OBJECT ON EMPTY EMPTY ARRAY ON ERROR),"
        + "JSON_QUERY(s,'strict " + path
        + "' WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY EMPTY OBJECT ON ERROR) FROM src",
        true);
  }

  @Test
  void terminalMemberUnionKeepsObjectKeysOrderingAndWrapperPolicies() throws Exception {
    verify(true, true, "SELECT id,JSON_QUERY(s,'strict $.a[\"z\",\"a\",\"missing\",\"z\"]'"
        + " EMPTY OBJECT ON EMPTY EMPTY ARRAY ON ERROR),"
        + "JSON_QUERY(s,'lax $.a[\"\\ud83d\\ude00\",\"?\",\"\\ue000\"]'"
        + " WITH CONDITIONAL ARRAY WRAPPER EMPTY OBJECT ON EMPTY EMPTY ARRAY ON ERROR) FROM src",
        true);
  }

  @ParameterizedTest
  @ValueSource(strings = {"$..a", "$.a..z", "$.a..*", "$.a[?(@.z)]", "$.a.length()", "$.a.size()",
      "$.a[*].z", "$.a.*.z", "$.a[*].z.v"})
  void recursiveSelectionExistenceFiltersAndContainerLengthsMatchFlink(String path)
      throws Exception {
    verify(true, true, "SELECT id,JSON_QUERY(s,'strict " + path
        + "' EMPTY OBJECT ON EMPTY EMPTY ARRAY ON ERROR),"
        + "JSON_QUERY(s,'lax " + path
        + "' WITH UNCONDITIONAL ARRAY WRAPPER EMPTY OBJECT ON EMPTY EMPTY ARRAY ON ERROR) FROM src",
        true);
  }

  @ParameterizedTest
  @ValueSource(strings = {"> 0", ">= 1", "< -1", "<= 0", "> 1"})
  void numericFiltersPreserveReleasedPrecisionAndPolicies(String comparison) throws Exception {
    String path = "$.a[?(@.z " + comparison + ")]";
    verify(true, true, "SELECT id,JSON_QUERY(s,'strict " + path
        + "' EMPTY ARRAY ON EMPTY EMPTY OBJECT ON ERROR),"
        + "JSON_QUERY(s,'lax " + path
        + "' WITH UNCONDITIONAL ARRAY WRAPPER EMPTY OBJECT ON EMPTY EMPTY ARRAY ON ERROR) FROM src",
        true);
  }

  @ParameterizedTest
  @ValueSource(strings = {"$.a[?(@.z == 1)]", "$.a[?(@.z != 1)]", "$.a[?(@.z==1)].t",
      "$.a[?(@.z!=1)].t", "$.a[?(@.z>0)].t.v", "$.a[?(@.z)].t"})
  void filtersPreserveReleasedEqualityAndProjectedMembers(String path) throws Exception {
    verify(true, true, "SELECT id,JSON_QUERY(s,'strict " + path
        + "' EMPTY ARRAY ON EMPTY EMPTY OBJECT ON ERROR),"
        + "JSON_QUERY(s,'lax " + path
        + "' WITH UNCONDITIONAL ARRAY WRAPPER EMPTY OBJECT ON EMPTY EMPTY ARRAY ON ERROR) FROM src",
        true);
  }

  @Test
  void caseSelectedPathsKeepPerRowModeAndParserState() throws Exception {
    String path = "CASE WHEN MOD(id,3)=0 THEN 'lax $.a' WHEN MOD(id,3)=1 THEN '$.a[-1]' "
        + "ELSE 'strict $' END";
    verify(true, true, "SELECT id,JSON_VALUE(s," + path + ") FROM src", true);
    if (tech.streamfusion.compat.FlinkTestCapabilities.DYNAMIC_JSON_QUERY) {
      verify(true, true, "SELECT id,JSON_QUERY(s," + path + "),"
          + "JSON_QUERY(s,'$.a') FROM src", true);
    }
  }

  @Test
  void consumersNestedBranchingAndErrorPoliciesRetainTheirGeneratedRoutes() throws Exception {
    for (String expression : List.of("JSON_QUERY(s,'$.a[*].z[*]')", "JSON_QUERY(s,'$.a[:]')",
        "JSON_QUERY(s,'$.a[?(@.z==1)].t[*]')", "JSON_QUERY(s,'$.a[?(@.z==01)]')",
        "JSON_QUERY(s,'$.a' ERROR ON ERROR)",
        "CHAR_LENGTH(JSON_QUERY(s,'$.a'))",
        "JSON_QUERY(CONCAT(s,''),'$.a')")) {
      // The ERROR controls must not select malformed/missing values in this retained-route test.
      String where = expression.contains("ERROR ON")
          ? " WHERE MOD(id," + DOCUMENTS.length + ")=0 AND MOD(id,17)<>0" : "";
      verify(true, false, "SELECT id," + expression + " FROM src" + where, false);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"JSON_QUERY", "JSON_VALUE"})
  void errorOnEmptyKeepsTheReleasedExceptionAndSkipsFilteredRows(String function) throws Exception {
    String sql = "SELECT id," + function + "(s,'lax $.missing' ERROR ON EMPTY) FROM src";
    var failure = NativeFailureParity.run(() -> TextTimeFunctionTestInputs.textRows("{}"),
        "SELECT " + function + "(s,'lax $.missing' ERROR ON EMPTY) FROM inputs");
    assertNotNull(failure.host().rootCause(), failure.toString());
    failure.assertFailure(failure.host().rootCause().getClass(),
        "Empty result of " + function + " function is not allowed",
        NativeFailureParity.Phase.ROW_EVALUATION, NativeFailureParity.Route.NATIVE);
    verify(true, false, sql + " WHERE id<0", true);
  }

  private static final String[] DOCUMENTS = {
      "{\"a\":[{\"z\":1},{},null,2,{\"z\":null},{\"z\":{\"v\":4}}]}",
      "{\"a\":{\"x\":{\"z\":1},\"y\":{\"z\":2},\"other\":7}}",
      "{\"a\":{\"z\":1,\"a\":2}}", "{\"a\":[1,2.5000,-0,1e10,1e-8]}",
      "{\"a\":null}", "{}", "{\"a\":true}", "{\"a\":\"/\\\"\\\\\\n\\u0000\"}",
      "{\"a\":[]} trailing", "{\"a\":{}}", "null", "true", "17", "\"text\"", "[1,2]",
      "bad", "{\"a\":[],\"bad\":}", "{\"a\":1,\"a\":{\"n\":2}}",
      "{\"a\":{\"dup\":1,\"d\\u0075p\":null,\"z\":-0.0000}}",
      "{\"a\":{\"\\uE000\":1,\"\\uD83D\\uDE00\":2,\"?\":3,\"\\uD800\":4}}",
      "{\"a\":[\"\\uD800\",\"\\uDC00\",\"\\uD800\\uD800\",\"\\uD83D\\uDE00\"]}",
      "{\"a\":{\"x\":\"\ud800\",\"?\":0,\"\ud800\":1},\"\ud800\":[0],\"?\":[1]}",
      "{\"a\":[0,1e309,1e-999,1.7976931348623159e308,-0.0]}",
      "{\"a\":{\"b\":[null,{\"d\":\"\u4e2d\ud83d\ude00\"}],\"x\":1234567890123456789012345678901234567890}}",
      "{\"a\":[[],{},[true,false]],\"[*,]\":[7]}",
      "{\"a\":{\"z\":[0],\"a\":{},\"z\":[{\"x\":1,\"x\":2}],\"?\":3,\"\ud83d\ude00\":4},"
          + "\"p0\":0,\"p1\":1,\"p2\":2,\"p3\":3,\"p4\":4,\"p5\":5,\"p6\":6,\"p7\":7}",
      "{\"a\":[{},[1,true,null],{\"z\":1,\"a\":-0}],"
          + "\"p0\":0,\"p1\":1,\"p2\":2,\"p3\":3,\"p4\":4,\"p5\":5,\"p6\":6,\"p7\":7}",
      "{\"a\":{\"text\":\"" + "x".repeat(40000) + "\"}}",
      "{\"a\":{\"n\":1e2147483648}}", "{\"a\":{\"n\":" + "1".repeat(1001) + "}}",
      "{\"a\":{\"n\":" + "[".repeat(1001) + "0" + "]".repeat(1001) + "}}",
      "{\"a\":[{\"z\":1.00000000000000000001},{\"z\":0.99999999999999999999},"
          + "{\"z\":-1.00000000000000000001},{\"z\":-0.0},{\"z\":null},{\"z\":\"2\"},{},"
          + "{\"z\":1e-9999},{\"z\":2147483648}]}",
      "{\"a\":[{\"z\":1},{\"z\":1e9999},{\"z\":-1e9999}]}",
      "{\"a\":{\"z\":1.25}}",
      "{\"a\":[null,2,\"s\",[],{\"t\":\"absent\"},{\"z\":null,\"t\":\"null\"},"
          + "{\"z\":true,\"t\":\"boolean\"},{\"z\":[1],\"t\":\"array\"},"
          + "{\"z\":1.0,\"t\":{\"v\":10}},{\"z\":\"1\",\"t\":null},"
          + "{\"z\":\"\\u0031\",\"t\":\"escaped\"},{\"z\":\"1.0\",\"t\":\"text\"},"
          + "{\"z\":1.000000000000000001},{\"z\":-2.3}]}",
      "{\"a\":{\"z\":1,\"t\":{\"v\":10}}}", "{\"a\":{\"z\":1}}",
      "{\"a\":[{\"z\":1e9999,\"t\":{\"v\":10}},{\"z\":1,\"t\":{\"v\":11}}]}",
      "{\"a\":{\"t\":\"absent\"}}"
  };

  private void verify(boolean nullable, boolean binary, String sql, boolean pure)
      throws Exception {
    var type = ROW(FIELD("id", INT().notNull()),
        FIELD("s", nullable ? STRING() : STRING().notNull()));
    var rowType = (RowType) type.getLogicalType();
    TreeMap<Integer, List<Object>> expected = null;
    Object expectedTypes = null;
    for (boolean nativeRun : new boolean[] {false, true}) {
      {
        var config = new Configuration();
        config.set(org.apache.flink.configuration.JobManagerOptions.JOB_STORE_MAX_CAPACITY, 2);
        var env = metrics.environment(config, 1, 0);
        var table = StreamTableEnvironment.create(env);
        var serializer = new RowDataSerializer(rowType);
        VerifiedUtf8Fixture.register(table, "src", sourceEnv -> sourceEnv.fromSequence(0, 5002).map(index -> {
          int id = index.intValue();
          int document = id % DOCUMENTS.length;
          // Retained job metrics also retain collected results; keep large edge documents once.
          if (id >= DOCUMENTS.length && document >= 25) document = id % 2;
          RowData row = GenericRowData.of(id, nullable && id % 17 == 0 ? null
              : StringData.fromString(DOCUMENTS[document]));
          return binary ? serializer.toBinaryRow(row).copy() : row;
        }).returns(InternalTypeInfo.of(rowType)), type);
        var scan = nativeRun ? NativePlanner.install(table) : null;
        var types = table.sqlQuery(sql).getResolvedSchema();
        if (nativeRun) assertEquals(expectedTypes, types); else expectedTypes = types;
        var actual = new TreeMap<Integer, List<Object>>();
        var result = table.executeSql(sql);
        String jobId = result.getJobClient().orElseThrow().getJobID().toString();
        try (var output = result.collect()) {
          while (output.hasNext()) {
            var row = output.next();
            var fields = new ArrayList<Object>();
            for (int i = 1; i < row.getArity(); i++) fields.add(row.getField(i));
            assertNull(actual.put((Integer) row.getField(0), fields));
          }
        }
        if (nativeRun) {
          assertEquals(pure, scan.functionExecutions().stream().allMatch(s -> s.contains("jvm=[]")),
              scan.explainSummary());
          assertEquals(expected.keySet(), actual.keySet(), sql);
          for (var entry : expected.entrySet()) {
            var values = actual.get(entry.getKey());
            assertEquals(entry.getValue().size(), values.size());
            for (int i = 0; i < values.size(); i++)
              assertEquals(entry.getValue().get(i), values.get(i), sql + ", row=" + entry.getKey()
                  + ", column=" + i);
          }
          assertTrue(scan.fallbackReasons().isEmpty(), scan.explainSummary());
          assertFalse(scan.functionExecutions().isEmpty(), scan.explainSummary());
          String function = sql.contains("JSON_QUERY") ? "JSON_QUERY" : "JSON_VALUE";
          assertTrue(scan.functionExecutions().stream().anyMatch(s -> s.contains(function)),
              scan.explainSummary());
          RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators().stream()
              .filter(row -> jobId.equals(row.get("jobId")))
              .collect(tech.streamfusion.compat.ListCollectors.toList()), "NativeCalc");
        } else expected = actual;
      }
    }
  }
}
