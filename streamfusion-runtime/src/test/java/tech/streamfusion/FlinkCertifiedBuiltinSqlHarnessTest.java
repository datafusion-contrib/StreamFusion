package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;

import java.math.BigDecimal;
import java.util.Arrays;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

class FlinkCertifiedBuiltinSqlHarnessTest {
  @Test
  void regexCertificatesIncludeEmptyMatchesAndJavaLiteralReplacement() throws Exception {
    BuiltinFunctionParity.assertParity(
        this::patterns,
        "SELECT REGEXP(s,p), REGEXP_REPLACE(s,p,r), REGEXP_EXTRACT(s,p,0), "
            + "REGEXP_EXTRACT(s,p,CAST(4294967296 AS BIGINT)) FROM src");
  }

  @Test
  void aLeadingRegexAnchorDoesNotMatchAfterAnAsciiLineBreak() throws Exception {
    BuiltinFunctionParity.assertParity(
        () -> BuiltinFunctionParity.environment(
            ROW(FIELD("s", STRING())),
            Arrays.asList(Row.of("abc"), Row.of("zabc"), Row.of("\nabc"), Row.of("\rabc"),
                Row.of("abc\n"), Row.of(""), Row.of((Object) null))),
        "SELECT REGEXP(s,'^abc'), REGEXP_REPLACE(s,'^abc','X') FROM src");
  }

  @Test
  void regexQuantifiersAndAbsoluteAnchorsMatchReleasedFlink() throws Exception {
    BuiltinFunctionParity.assertParity(
        () -> BuiltinFunctionParity.environment(
            ROW(FIELD("s", STRING()), FIELD("p", STRING())),
            Arrays.asList(
                Row.of("aaaa", "a{2,3}"),
                Row.of("xaaaa", "(?:a{2,3}?)"),
                Row.of("aaaa", "(a+?)a"),
                Row.of("abc", "a?bc"),
                Row.of("abc", "\\Aabc\\z"),
                Row.of("abc\n", "\\Aabc\\z"),
                Row.of("aaab", "a{2,}b"),
                Row.of("abc", "(z{1,2})|abc"),
                Row.of("abc", "a{0,2}?"),
                Row.of(null, "abc"),
                Row.of("abc", null))),
        "SELECT REGEXP(s,p), REGEXP_REPLACE(s,p,'$1'), "
            + "REGEXP_EXTRACT(s,p,0), REGEXP_EXTRACT(s,p,1) FROM src");
  }

  @Test
  void regexPositionsAndCountsPreserveJavaEmptyMatchProgression() throws Exception {
    tech.streamfusion.compat.FlinkTestCapabilities.requireSqlFunction("REGEXP_COUNT");
    BuiltinFunctionParity.assertParity(
        this::patterns, "SELECT REGEXP_COUNT(s,p), REGEXP_INSTR(s,p), REGEXP_SUBSTR(s,p) FROM src");
  }

  @Test
  void likeEscapeAndSimilarPreserveNewlinesAndDynamicPatterns() throws Exception {
    BuiltinFunctionParity.assertParity(
        () ->
            BuiltinFunctionParity.environment(
                ROW(FIELD("s", STRING()), FIELD("p", STRING()), FIELD("e", STRING())),
                Arrays.asList(
                    Row.of("a_b", "a!_b", "!"),
                    Row.of("a\nb", "a_b", "!"),
                    Row.of("a\rb", "a%b", "!"),
                    Row.of("abc", "a(b|d)c", "!"),
                    Row.of("ac", "a.c", "!"),
                    Row.of(null, "%", "!"))),
        "SELECT s LIKE p ESCAPE e, s NOT LIKE p ESCAPE e, s SIMILAR TO p, s NOT SIMILAR TO p FROM"
            + " src");
  }

  @Test
  void likeEscapeMatchesUnicodeCodePointsAndJavaLineTerminators() throws Exception {
    BuiltinFunctionParity.assertParity(
        () -> BuiltinFunctionParity.environment(
            ROW(FIELD("s", STRING()), FIELD("p", STRING()), FIELD("e", STRING())),
            Arrays.asList(
                Row.of("厦🙂门", "厦_门", "界"),
                Row.of("厦🙂门", "厦__门", "界"),
                Row.of("🙂界_", "_界界界_", "界"),
                Row.of("🙂ab界", "%_b界", "!"),
                Row.of("🙂ab界", "%_x界", "!"),
                Row.of("\u2028", "_", "!"),
                Row.of("\u0085", "%", "!"))),
        "SELECT s LIKE p ESCAPE e, s NOT LIKE p ESCAPE e FROM src");
  }

  @Test
  void timestampParsingPreservesSmartCalendarAndDynamicNumericFormats() throws Exception {
    BuiltinFunctionParity.assertParity(
        () -> BuiltinFunctionParity.environment(
            ROW(FIELD("s", STRING()), FIELD("p", STRING())),
            Arrays.asList(
                Row.of("1969-12-31 23:59:59.123456789", "yyyy-MM-dd HH:mm:ss.SSSSSSSSS"),
                Row.of("2001-02-31 24:00:00", "yyyy-MM-dd HH:mm:ss"),
                Row.of("2000-02-29", "yyyy-MM-dd"),
                Row.of("2024-01-02 03:04:05", null),
                Row.of(null, "yyyy/MM/dd"))),
        "SELECT TO_TIMESTAMP(s), TO_TIMESTAMP(s,p) FROM src");
  }

  @Test
  void formattedStringEpochsPreserveFractionalPrecisionAndFixedOffsets() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(tech.streamfusion.compat.CanonicalTestCompat.flink22(),
        "released Flink 1.18 has no text TO_TIMESTAMP_LTZ overload");
    BuiltinFunctionParity.assertParity(
        () -> BuiltinFunctionParity.environment(
            ROW(FIELD("s", STRING()), FIELD("z", STRING())),
            Arrays.asList(
                Row.of("1969-12-31 23:59:59.123456789", "+01:00"),
                Row.of("1970-01-01 00:00:00.555555555", "-11:00"),
                Row.of("2001-02-31 24:00:00.000000000", "UTC"),
                Row.of(null, "UTC"))),
        "SELECT TO_TIMESTAMP_LTZ(s), TO_TIMESTAMP_LTZ(s,'yyyy-MM-dd HH:mm:ss.SSSSSSSSS'), "
            + "TO_TIMESTAMP_LTZ(s,'yyyy-MM-dd HH:mm:ss.SSSSSSSSS',z) FROM src");
  }

  @Test
  void legacyNumericFormatsAndFixedZoneConversionsMatchFlink() throws Exception {
    BuiltinFunctionParity.assertParity(
        () -> BuiltinFunctionParity.environment(
            ROW(FIELD("s", STRING()), FIELD("p", STRING()), FIELD("z", STRING())),
            Arrays.asList(
                Row.of("1969-12-31 23:59:59", "yyyy-MM-dd HH:mm:ss", "GMT-04:00"),
                Row.of("2000-02-29 08:12:04", "yyyy-MM-dd HH:mm:ss", "GMT+05:30"),
                Row.of("2024-01-02 00:00:00", "yyyy-MM-dd HH:mm:ss", "UTC"),
                Row.of(null, "yyyy/MM/dd", null))),
        "SELECT TO_DATE(s,p), UNIX_TIMESTAMP(s), UNIX_TIMESTAMP(s,p), "
            + "CONVERT_TZ(s,z,'GMT+02:00') FROM src");
  }

  @Test
  void dynamicNumericDateFormatsPreserveQuotesAndFractions() throws Exception {
    BuiltinFunctionParity.assertParity(
        () -> BuiltinFunctionParity.environment(
            ROW(FIELD("t", TIMESTAMP(9)), FIELD("p", STRING())),
            Arrays.asList(
                Row.of(java.time.LocalDateTime.parse("1969-12-31T23:59:59.123456789"),
                    "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS"),
                Row.of(java.time.LocalDateTime.parse("2000-02-29T08:12:04.123"), "yyMMdd 'o''clock'"),
                Row.of(null, "ss.S"),
                Row.of(java.time.LocalDateTime.parse("2024-01-02T00:00:00"), null))),
        "SELECT DATE_FORMAT(t,p) FROM src");
  }

  @Test
  void temporalCastsPreservePrecisionAcrossEpochAndNulls() throws Exception {
    BuiltinFunctionParity.assertParity(
        () -> BuiltinFunctionParity.environment(
            ROW(FIELD("d", STRING()), FIELD("t", STRING()), FIELD("s", STRING()),
                FIELD("ts", TIMESTAMP(9))),
            Arrays.asList(
                Row.of("1969-12-31", "23:59:59", "1969-12-31 23:59:59.000000001",
                    java.time.LocalDateTime.parse("1969-12-31T23:59:59.120340001")),
                Row.of("2000-02-29", "01:02:03", "2000-02-29 01:02:03.123456789",
                    java.time.LocalDateTime.parse("2000-02-29T01:02:03")),
                Row.of(null, null, null, null))),
        "SELECT CAST(d AS DATE), CAST(t AS TIME), CAST(s AS TIMESTAMP(0)), "
            + "CAST(s AS TIMESTAMP(3)), TRY_CAST(s AS TIMESTAMP(9)), CAST(ts AS STRING) FROM src");
  }

  @Test
  void bmpRegexUsesJavaCharacterClassesAndUtf16Positions() throws Exception {
    var input = Arrays.asList(
        Row.of("厦🙂门", "门"),
        Row.of("厦门 １2", "\\d"),
        Row.of("厦门 １2", "\\w"),
        Row.of("é汉", ".."),
        Row.of("\u2028中", "."),
        Row.of("abcé", "[a-zé]+"),
        Row.of("é", ""),
        Row.of(null, "é"));
    var type = ROW(FIELD("s", STRING()), FIELD("p", STRING()));
    BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, input),
        "SELECT REGEXP(s,p), REGEXP_EXTRACT(s,p,0), REGEXP_REPLACE(s,p,'X') FROM src");
    if (tech.streamfusion.compat.CanonicalTestCompat.flink22()) {
      BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, input),
          "SELECT REGEXP_INSTR(s,p), REGEXP_COUNT(s,p) FROM src");
    }
  }

  @Test
  void rawUrlPartsAndLiteralQueryKeysMatchJavaUrl() throws Exception {
    BuiltinFunctionParity.assertParity(
        () ->
            BuiltinFunctionParity.environment(
                ROW(FIELD("s", STRING()), FIELD("p", STRING()), FIELD("k", STRING())),
                Arrays.asList(
                    Row.of("http://user:pw@EXAMPLE.com:80/a/../b?a=b=c&a.b=x+y", "QUERY", "a=b"),
                    Row.of("https://host?", "PATH", "a.b"),
                    Row.of("http://[::1]/x", "HOST", "x"),
                    Row.of("not a URL", "HOST", "x"),
                    Row.of(null, null, null))),
        "SELECT PARSE_URL(s,p), PARSE_URL(s,'FILE'), PARSE_URL(s,'QUERY',k) FROM src");
  }

  @Test
  void printfDecimalFormattingWidthIndicesAndNullsMatchFormatter() throws Exception {
    tech.streamfusion.compat.FlinkTestCapabilities.requireSqlFunction("PRINTF");
    BuiltinFunctionParity.assertParity(
        () ->
            BuiltinFunctionParity.environment(
                ROW(FIELD("n", BIGINT()), FIELD("d", DECIMAL(20, 3)), FIELD("s", STRING())),
                Arrays.asList(
                    Row.of(42L, new BigDecimal("12.345"), "text"),
                    Row.of(Long.MIN_VALUE, new BigDecimal("-0.001"), "a"),
                    Row.of(null, null, null))),
        "SELECT PRINTF('%1$+020d|%2$.2f|%3$-8.3s',n,d,s), PRINTF('%x',n), "
            + "PRINTF('%s',d), PRINTF('%+08.2f',d), PRINTF('%+s',s) FROM src");
  }

  @Test
  void printfUppercaseCharacterAndNullLiteralMatchFormatter() throws Exception {
    tech.streamfusion.compat.FlinkTestCapabilities.requireSqlFunction("PRINTF");
    BuiltinFunctionParity.assertParity(
        () ->
            BuiltinFunctionParity.environment(
                ROW(FIELD("i", INT())),
                Arrays.asList(Row.of(97), Row.of(122), Row.of((Object) null))),
        "SELECT PRINTF('%c|%C',i,i), PRINTF('%c',CAST(i AS BIGINT)), "
            + "PRINTF('%.2147483648s',i) FROM src");
  }

  @Test
  void similarDoubledRegexEscapeRetainsFlinkTranslation() throws Exception {
    BuiltinFunctionParity.assertParity(
        () ->
            BuiltinFunctionParity.environment(
                ROW(FIELD("s", STRING()), FIELD("p", STRING()), FIELD("e", STRING())),
                Arrays.asList(
                    Row.of("x", "..", "."),
                    Row.of(".", "..", "."),
                    Row.of("", "$$", "$"),
                    Row.of("$", "$$", "$"),
                    Row.of("aa", "a++a", "!"))),
        "SELECT s SIMILAR TO p ESCAPE e FROM src");
  }

  @Test
  void literalLikeEscapeRetainsFlinkCodeGenerationSpecialization() throws Exception {
    var comparison =
        NativeFailureParity.run(
            () ->
                BuiltinFunctionParity.environment(
                    ROW(FIELD("s", STRING())),
                    Arrays.asList(Row.of("abc"), Row.of("abcd"), Row.of((Object) null))),
            "SELECT s LIKE 'abc' ESCAPE '', s LIKE 'ab%' ESCAPE '', s LIKE 'a!_b' ESCAPE '!' FROM"
                + " src");
    if (comparison.host().failure() == null) {
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
    } else {
      org.junit.jupiter.api.Assertions.assertEquals(
          "Invalid escape character ''", comparison.host().rootCause().getMessage());
      org.junit.jupiter.api.Assertions.assertNotNull(comparison.nativeRun().failure());
      org.junit.jupiter.api.Assertions.assertEquals(
          comparison.host().rootCause().getClass(), comparison.nativeRun().rootCause().getClass());
      org.junit.jupiter.api.Assertions.assertEquals(
          comparison.host().rootCause().getMessage(),
          comparison.nativeRun().rootCause().getMessage());
    }
  }

  private TableEnvironment patterns() {
    return BuiltinFunctionParity.environment(
        ROW(FIELD("s", STRING()), FIELD("p", STRING()), FIELD("r", STRING())),
        Arrays.asList(
            Row.of("aa", "a*", "$1"),
            Row.of("a\rb", ".", "X"),
            Row.of("abc", "", "X"),
            Row.of("ab", "a(?=b)", "X"),
            Row.of("aab", "(a)\\1", "X"),
            Row.of("abc", "[", "X"),
            Row.of("\ud800", ".", "X"),
            Row.of("\ud800", "\\p{Cs}", "X"),
            Row.of(null, null, null)));
  }
}
