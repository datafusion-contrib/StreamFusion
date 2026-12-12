package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;

import java.math.BigDecimal;
import java.util.List;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class NativeExactScalarExtensionsBenchmark {
  @Test
  void releasedComparisonJobs() throws Exception {
    var type = ROW(FIELD("id", INT()), FIELD("s", STRING()), FIELD("document", STRING()),
        FIELD("d", DECIMAL(18, 3)), FIELD("x", DOUBLE()), FIELD("y", DOUBLE()));
    List<String[]> cases = List.of(
        new String[] {"text_decimal", "TRY_CAST(s AS DECIMAL(18,3)),TRY_CAST(s AS DECIMAL(38,9))"},
        new String[] {"float_cast", "TRY_CAST(s AS DOUBLE),CAST(x AS CHAR(18)),TRY_CAST(y AS DECIMAL(18,6))"},
        new String[] {"floating_predicate_cast",
            "CAST((x+y)/y > x AS STRING),TRY_CAST((x-y) <= (x*y) AS VARCHAR(4))"},
        new String[] {"decimal_predicate_cast",
            "CAST((d+d) <= (d-d) AS STRING),TRY_CAST(((d*d)*d) IS NULL AS VARCHAR(4))"},
        new String[] {"ascii_character_width",
            "CAST(CAST(id AS STRING) AS CHAR(8)),TRY_CAST(CAST(id AS STRING) AS VARCHAR(4))"},
        new String[] {"text_character_width",
            "CAST(s AS CHAR(8)),TRY_CAST(s AS VARCHAR(4))"},
        new String[] {"non_null_decimal_text",
            "CAST(-ABS(d*d) AS STRING),CHAR_LENGTH(CAST(-ABS(d*d) AS CHAR(12)))"},
        new String[] {"non_null_decimal_divisor",
            "CONCAT(CAST(d/3.0 AS STRING),'!'),CHAR_LENGTH(CAST(MOD(d,3.0) AS VARCHAR(9)))"},
        new String[] {"non_null_mixed_decimal", "CONCAT(CAST(d*(id-1) AS STRING),'!')"},
        new String[] {"json_selection", "JSON_QUERY(document,'$.a[0,3,1]' WITH UNCONDITIONAL ARRAY WRAPPER)"},
        new String[] {"json_constructor", "JSON_ARRAY(JSON_OBJECT('x' VALUE d),JSON_ARRAY(id))"},
        new String[] {"fixed_math", "DEGREES(x),ASIN(x),ATAN2(x,y),SINH(x),ROUND(y,2),TRUNCATE(y,3)"},
        new String[] {"floating_runtime_round", "ROUND(x,id),TRUNCATE(y,id)"},
        new String[] {"arm_math", "EXP(x),TAN(x),POWER(x,y),LOG10(x),LOG(x,y)"},
        new String[] {"arm_trig", "SIN(x),COS(x),SIN(x+y),COS(x-y)"},
        new String[] {"arm_computed_math",
            "EXP(x+y),TAN(x-y),POWER(x+y,x-y),LOG10(x+y),LOG(x-y,x+y)"},
        new String[] {"arm_decimal_math", "EXP(d),TAN(d),POWER(d,y),LOG10(d),LOG(d,y)"},
        new String[] {"arm_half_power", "POWER(x+y,0.5),POWER(x-y,0.5)"},
        new String[] {"arm_stddev", "STDDEV(y),STDDEV_POP(y),STDDEV_SAMP(y)"},
        new String[] {"raw_json", "JSON_ARRAY(JSON(document))"},
        new String[] {"raw_json_array_multi", "JSON_ARRAY(JSON(document),JSON(s))"},
        new String[] {"raw_json_object", "JSON_OBJECT('x' VALUE JSON(document))"},
        new String[] {"runtime_json_path", "JSON_VALUE(document,s)"},
        new String[] {"runtime_json_value_size", "JSON_VALUE(document,s)"},
        new String[] {"runtime_json_query", "JSON_QUERY(document,s)"},
        new String[] {"json_numeric_filter", "JSON_QUERY(document,'$.a[?(@.z > 0)]')"},
        new String[] {"json_filter_projection", "JSON_QUERY(document,'$.a[?(@.z==2)].z')"},
        new String[] {"runtime_json_numeric_filter", "JSON_QUERY(document,s)"},
        new String[] {"runtime_json_terminal_query", "JSON_QUERY(document,s)"},
        new String[] {"runtime_json_member_query", "JSON_QUERY(document,s)"});
    String selection = System.getProperty("native.scalar.cases");
    List<String> runtimePaths = List.of("strict $.n", "lax $.b[-1]", "$.u.z", "$.missing", "$.b[0]");
    List<String> runtimeQueryPaths = List.of("strict $.b", "lax $.u", "$.b", "$.missing", "$.u");
    List<String> numericFilterPaths = List.of("$.a[?(@.z > 0)]", "$.a[?(@.z <= 0)]",
        "strict $.a[?(@.z >= 1)]", "lax $.a[?(@.z < -1)]", "$.missing[?(@.z>0)]");
    List<String> terminalPaths = List.of("$.a[*]", "$.a[0,-1,1]", "lax $.a[-3:]", "$.a[*].z",
        "$.a[?(@.z)]", "$.a..z");
    List<String> memberPaths = List.of("$.a['n','z']", "$.a[\"z\",\"n\",\"n\",\"absent\"]",
        "$.a['absent','missing']", "lax $.a.length()", "$.a.size()");
    List<String> valueSizePaths = List.of("$.a.length()", "lax $.a.size()", "$.a[0,2].z",
        "$.a[*].z", "$['a'][0]['z']");
    List<String> characterInputs = List.of("", "plain", "long ASCII text", "😀中文a", "abcdefg😀z");
    for (String[] entry : cases) {
      if (selection != null && !List.of(selection.split(",")).contains(entry[0])) continue;
      boolean rawJsonArray = entry[0].equals("raw_json_array_multi");
      boolean rawJson = entry[0].equals("raw_json") || entry[0].equals("raw_json_object") || rawJsonArray;
      boolean runtimePath = entry[0].equals("runtime_json_path");
      boolean runtimeValueSize = entry[0].equals("runtime_json_value_size");
      boolean runtimeQuery = entry[0].equals("runtime_json_query");
      boolean runtimeNumericFilter = entry[0].equals("runtime_json_numeric_filter");
      boolean numericFilter = runtimeNumericFilter || entry[0].equals("json_numeric_filter")
          || entry[0].equals("json_filter_projection");
      boolean runtimeTerminalSelector = entry[0].equals("runtime_json_terminal_query");
      boolean runtimeMember = entry[0].equals("runtime_json_member_query");
      boolean textCharacterWidth = entry[0].equals("text_character_width");
      boolean runtimeFloatingRound = entry[0].equals("floating_runtime_round");
      boolean nonNullMixedDecimal = entry[0].equals("non_null_mixed_decimal");
      boolean nonNullDecimal = nonNullMixedDecimal || entry[0].equals("non_null_decimal_text")
          || entry[0].equals("non_null_decimal_divisor");
      boolean standardDeviation = entry[0].equals("arm_stddev");
      if (selection == null && (rawJson || runtimePath || runtimeQuery || numericFilter || standardDeviation || runtimeValueSize
          || runtimeFloatingRound || runtimeTerminalSelector || runtimeMember || nonNullDecimal
          || entry[0].equals("arm_decimal_math") || entry[0].equals("arm_half_power")
          || entry[0].equals("arm_computed_math") || entry[0].equals("arm_trig")
          || textCharacterWidth || entry[0].equals("ascii_character_width") || entry[0].endsWith("_predicate_cast"))) continue;
      String sql = standardDeviation
          ? "SELECT MOD(id,64) AS k," + entry[1] + " FROM src GROUP BY MOD(id,64)"
          : "SELECT " + entry[1] + " FROM src";
      var inputType = nonNullDecimal
          ? ROW(FIELD("id", nonNullMixedDecimal ? INT().notNull() : INT()), FIELD("s", STRING()),
              FIELD("document", STRING()),
              FIELD("d", DECIMAL(18, 3).notNull()), FIELD("x", DOUBLE()), FIELD("y", DOUBLE()))
          : type;
      BasicTypeBenchmark.run(entry[0], sql,
          false, false, standardDeviation ? "NativeColumnarGroupAggregate" : "NativeCalc", inputType, index -> {
            double x = (index % 2001 - 1000) / 1000.0;
            double y = (index % 7341 - 3670) / 3.33;
            String text;
            if (index % 11 == 0) text = null;
            else if (index % 11 == 1) text = "bad";
            else if (index % 11 == 2) text = Double.toHexString(y);
            else if (index % 11 == 3) text = "00.00999e+2";
            else text = index % 50000 + ".005";
            if (textCharacterWidth && index % 11 != 0) {
              text = characterInputs.get((int) (index % characterInputs.size()));
            } else if (runtimePath && index % 11 != 0) {
              text = runtimePaths.get((int) (index % runtimePaths.size()));
            } else if (runtimeValueSize && index % 11 != 0) {
              text = valueSizePaths.get((int) (index % valueSizePaths.size()));
            } else if (runtimeQuery && index % 11 != 0) {
              text = runtimeQueryPaths.get((int) (index % runtimeQueryPaths.size()));
            } else if (runtimeNumericFilter && index % 11 != 0) {
              text = numericFilterPaths.get((int) (index % numericFilterPaths.size()));
            } else if (runtimeTerminalSelector && index % 11 != 0) {
              text = terminalPaths.get((int) (index % terminalPaths.size()));
            } else if (runtimeMember && index % 11 != 0) {
              text = memberPaths.get((int) (index % memberPaths.size()));
            } else if (rawJsonArray && index % 11 != 0) {
              text = "[" + index + ",null,true]";
            }
            String object = null;
            if (index % 13 != 0) {
              if (rawJson) {
                object = "{\"z\":" + index + ",\"a\":[true,1.2300,null],\"p\":\"text\"}";
              } else if (runtimePath || runtimeQuery) {
                object = "{\"n\":" + index + ",\"b\":[false,\"text\"],\"u\":{\"z\":12.30}}";
              } else if (runtimeMember) {
                object = "{\"a\":{\"z\":[" + index + ",null],\"n\":1.25}}";
              } else if (numericFilter || runtimeTerminalSelector || runtimeValueSize) {
                object = "{\"a\":[{\"z\":" + index + ".25},{\"z\":-" + index
                    + "},{\"z\":\"2\"},{\"n\":true}],\"p\":\"text\"}";
              } else if (index % 13 == 1) {
                object = "bad";
              } else {
                object = "{\"a\":[" + index + ",null,\"中\",{\"color\":\"blue\"}],\"padding\":\""
                    + "abc".repeat(32) + "\"}";
              }
            }
            int id = runtimeFloatingRound ? (int) (index % 17) - 8 : index.intValue();
            return Row.of(id, text, object, BigDecimal.valueOf(index % 99999, 3), x, y);
          });
    }
  }
}
