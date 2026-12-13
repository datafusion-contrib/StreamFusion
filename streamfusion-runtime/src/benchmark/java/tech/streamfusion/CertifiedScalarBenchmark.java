package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;

import java.nio.charset.StandardCharsets;
import java.util.Formatter;
import java.util.Locale;
import java.util.function.BiConsumer;
import java.util.regex.Pattern;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.functions.SqlLikeUtils;
import org.apache.flink.table.runtime.functions.SqlFunctionUtils;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.utils.DateTimeUtils;
import org.apache.flink.table.utils.DateTimeUtils.TimeUnitRange;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import tech.streamfusion.planner.NativePlanner;

/** Prepared BinaryRowData control for the Rust certified_scalars driver. */
@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class CertifiedScalarBenchmark {
  private static volatile long consumed;

  @Test
  void byteBackedText() {
    int iterations = Integer.getInteger("byte.text.iterations", 256);
    int warmups = Integer.getInteger("byte.text.warmups", 5);
    int trials = Integer.getInteger("byte.text.trials", 7);
    var serializer = new RowDataSerializer((RowType) ROW(FIELD("s", STRING())).getLogicalType());
    var needle = BinaryStringData.fromString("match");
    System.out.println("function,input,distribution,bytes,trial,warmup,ns_per_row,checksum");
    for (String mode : new String[] {"ascii", "unicode", "mixed"}) {
      for (int width : new int[] {24, 192, 768}) {
        String prefix = mode.equals("ascii") ? "a".repeat(width) : "中".repeat(width / 3);
        var generic = new RowData[1024];
        var binary = new RowData[1024];
        for (int row = 0; row < generic.length; row++) {
          var bytes = (prefix + (row % 2 == 0 ? "match" : "other")).getBytes(StandardCharsets.UTF_8);
          if (mode.equals("mixed") && row % 1000 == 1) bytes[0] = (byte) 0xff;
          generic[row] = GenericRowData.of(row % 31 == 0 ? null : BinaryStringData.fromBytes(bytes));
          binary[row] = serializer.toBinaryRow(generic[row]).copy();
        }
        for (boolean binaryRows : new boolean[] {false, true}) {
          var rows = binaryRows ? binary : generic;
          for (boolean length : new boolean[] {true, false}) {
            for (int trial = 0; trial < warmups + trials; trial++) {
              long checksum = 0;
              long start = System.nanoTime();
              for (int iteration = 0; iteration < iterations; iteration++) {
                for (RowData row : rows) {
                  if (row.isNullAt(0)) continue;
                  var value = (BinaryStringData) row.getString(0);
                  checksum += length ? value.numChars() : SqlFunctionUtils.position(needle, value);
                }
              }
              double ns = (System.nanoTime() - start) / (double) (iterations * rows.length);
              consumed = checksum;
              System.out.printf(
                  Locale.ROOT,
                  "%s,%s,%s,%d,%d,%s,%.3f,%d%n",
                  length ? "CHAR_LENGTH" : "POSITION",
                  binaryRows ? "binary" : "generic",
                  mode,
                  width + 5,
                  trial,
                  trial < warmups,
                  ns,
                  checksum);
            }
          }
        }
      }
    }
  }

  @Test
  void preparedExtendedTextFunctions() throws Exception {
    int count = Integer.getInteger("certified.rows", 131072);
    int bytes = Integer.getInteger("certified.bytes", 264);
    int warmups = Integer.getInteger("certified.warmups", 3);
    int runs = Integer.getInteger("certified.runs", 5);
    int urlCardinality = Integer.getInteger("certified.urlCardinality", 1);
    String payload = " abC def_09 ".repeat(bytes / 12 + 1).substring(0, bytes);
    var type = (RowType) ROW(FIELD("u", STRING()), FIELD("s", STRING()),
        FIELD("b", BYTES()), FIELD("c", STRING())).getLogicalType();
    var serializer = new RowDataSerializer(type);
    var rows = new RowData[1024];
    var samples = new String[] {"中文", "été €", "中🙂", "中🙂"};
    var charsets = new String[] {"CP936", "windows-1252", "UTF-16LE", "UTF-8"};
    for (int i = 0; i < rows.length; i++) {
      String url = "url:HTTPS://[2001:db8::1]/" + payload + "/中/" + i % urlCardinality;
      String value = samples[i % 4].repeat(bytes / 8 + 1) + i;
      String charset = charsets[i % 4];
      rows[i] = serializer.toBinaryRow(GenericRowData.of(StringData.fromString(url),
          StringData.fromString(value), value.getBytes(charset), StringData.fromString(charset)))
          .copy();
    }
    for (String query : new String[] {"PARSE_URL_EXTENDED", "ENCODE_RUNTIME", "DECODE_RUNTIME"}) {
      for (int trial = 0; trial < warmups + runs; trial++) {
        long checksum = 0;
        long timer = System.nanoTime();
        for (int i = 0; i < count; i++) {
          RowData row = rows[i % rows.length];
          switch (query) {
            case "PARSE_URL_EXTENDED":
              checksum += hash(SqlFunctionUtils.parseUrl(row.getString(0).toString(), "PATH"));
              break;
            case "ENCODE_RUNTIME":
              checksum += hash(row.getString(1).toString().getBytes(row.getString(3).toString()));
              break;
            case "DECODE_RUNTIME":
              checksum += hash(new String(row.getBinary(2), row.getString(3).toString()));
              break;
            default:
              throw new AssertionError(query);
          }
        }
        consumed = checksum;
        System.out.printf(Locale.ROOT, "%s,flink,%d,%d,%d,%s,%.9f,%d,%d%n",
            query, bytes, count, trial, trial < warmups, (System.nanoTime() - timer) / 1e9,
            checksum, urlCardinality);
      }
    }
  }

  @Test
  void jsonUnionCompleteJob() throws Exception {
    String document = "CASE MOD(id, 5) "
        + "WHEN 0 THEN '{\"v\":\"plain\"}' WHEN 1 THEN '{\"v\":\"\\uD800\"}' "
        + "WHEN 2 THEN '{\"v\":\"?\"}' WHEN 3 THEN '{\"v\":\"😀\"}' END";
    String projection = "SELECT id, JSON_VALUE(" + document + ", '$.v') FROM inputs ";
    String sql = "INSERT INTO out_rows " + projection + "WHERE MOD(id, 2) = 0 "
        + "UNION ALL " + projection + "WHERE MOD(id, 2) = 1";
    completeTextJob("JSON_UNION_JOB", sql, true, (env, table) ->
        table.createTemporaryView("inputs", env.fromSequence(0, jobRows() - 1)
            .map(Row::of).returns(Types.ROW_NAMED(new String[] {"id"}, Types.LONG))));
  }

  @Test
  void extendedUrlCompleteJob() throws Exception {
    String prefix = "url:HTTPS://[2001:db8::1]/" + " abC def_09 ".repeat(22) + "/中/";
    completeTextJob("PARSE_URL_JOB",
        "INSERT INTO out_rows SELECT id, PARSE_URL(u, 'PATH') FROM inputs", false,
        (env, table) -> table.createTemporaryView("inputs",
            env.fromSequence(0, jobRows() - 1)
                .map(id -> Row.of(id, prefix + id % 1024))
                .returns(Types.ROW_NAMED(new String[] {"id", "u"}, Types.LONG, Types.STRING))));
  }

  private static long jobRows() {
    return Long.getLong("certified.rows", 500_000L);
  }

  private static void completeTextJob(
      String benchmark,
      String sql,
      boolean previousFallback,
      BiConsumer<StreamExecutionEnvironment, StreamTableEnvironment> setup)
      throws Exception {
    int warmups = Integer.getInteger("certified.warmups", 2);
    int runs = Integer.getInteger("certified.runs", 5);
    boolean previous = Boolean.getBoolean("certified.previous");
    for (int trial = 0; trial < warmups + runs; trial++) {
      for (int turn = 0; turn < (previous ? 1 : 2); turn++) {
        boolean useNative = previous || (trial + turn) % 2 == 1;
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var tables = StreamTableEnvironment.create(env);
        setup.accept(env, tables);
        tables.executeSql("CREATE TABLE out_rows (id BIGINT, v STRING) WITH ('connector'='blackhole')");
        var scan = useNative ? NativePlanner.install(tables) : null;
        long start = System.nanoTime();
        tables.executeSql(sql).await();
        double seconds = (System.nanoTime() - start) / 1e9;
        if (scan != null && (scan.substitutions() > 0) == (previous && previousFallback)) {
          throw new IllegalStateException(scan.explainSummary());
        }
        System.out.printf(Locale.ROOT, "%s,%s,%d,%d,%s,%.9f%n", benchmark,
            previous ? "previous" : useNative ? "native" : "flink", jobRows(),
            trial, trial < warmups, seconds);
      }
    }
  }

  @Test
  void preparedProductionFunctions() {
    int count = Integer.getInteger("certified.rows", 131072);
    int bytes = Integer.getInteger("certified.bytes", 264);
    int warmups = Integer.getInteger("certified.warmups", 3);
    int runs = Integer.getInteger("certified.runs", 5);
    int urlCardinality = Integer.getInteger("certified.urlCardinality", 1);
    if (urlCardinality < 1 || urlCardinality > 1024)
      throw new IllegalArgumentException("URL cardinality must be 1..1024");
    String payload = " abC def_09 ".repeat(bytes / 12 + 1).substring(0, bytes);
    String url = ("http://example.org/" + payload).replace(' ', 'x');
    var type =
        (RowType)
            ROW(
                    FIELD("s", STRING()),
                    FIELD("n", BIGINT()),
                    FIELD("u", STRING()),
                    FIELD("d", DATE()),
                    FIELD("ts", TIMESTAMP(9)),
                    FIELD("f", STRING()))
                .getLogicalType();
    var serializer = new RowDataSerializer(type);
    RowData[] rows = new RowData[1024];
    for (int i = 0; i < rows.length; i++)
      rows[i] =
          serializer
              .toBinaryRow(
                  GenericRowData.of(
                      StringData.fromString(payload),
                      (long) i - 512,
                      StringData.fromString(
                          urlCardinality == 1 ? url : url + "/" + (i % urlCardinality)),
                      10957 + i,
                      TimestampData.fromEpochMillis((10957L + i) * 86400000 + 45296123, 456789),
                      StringData.fromString(i < 512 ? "中%1$(020d" : "文%1$#020X")))
              .copy();
    var regexp = Pattern.compile("a");
    // Literal LIKE/SIMILAR patterns are compiled outside timing, as in generated stock Calc.
    var like = Pattern.compile(SqlLikeUtils.sqlToRegexLike("%!_%", "!"));
    var similar = Pattern.compile(SqlLikeUtils.sqlToRegexSimilar(".*", null));
    for (String name :
        new String[] {
          "REGEXP_COUNT",
          "LIKE_ESCAPE",
          "SIMILAR",
          "PARSE_URL",
          "PRINTF",
          "PRINTF_RUNTIME_UNICODE",
          "YEAR_DATE",
          "FLOOR_MONTH",
          "ADD_MONTH",
          "GREATEST_TIMESTAMP"
        }) {
      for (int trial = 0; trial < warmups + runs; trial++) {
        long checksum = 0;
        long timer = System.nanoTime();
        for (int i = 0; i < count; i++) {
          RowData row = rows[i % 1024];
          switch (name) {
            case "REGEXP_COUNT":
              var matcher = regexp.matcher(row.getString(0).toString());
              while (matcher.find()) checksum++;
              break;
            case "LIKE_ESCAPE":
              checksum += like.matcher(row.getString(0).toString()).matches() ? 1 : 0;
              break;
            case "SIMILAR":
              checksum += similar.matcher(row.getString(0).toString()).matches() ? 1 : 0;
              break;
            case "PARSE_URL":
              checksum += hash(SqlFunctionUtils.parseUrl(row.getString(2).toString(), "PATH"));
              break;
            case "PRINTF":
              var builder = new StringBuilder();
              try (var formatter = new Formatter(builder, Locale.US)) {
                formatter.format("n=%020d", row.getLong(1));
              }
              checksum += hash(builder.toString());
              break;
            case "PRINTF_RUNTIME_UNICODE":
              var dynamic = new StringBuilder();
              try (var formatter = new Formatter(dynamic, Locale.US)) {
                formatter.format(row.getString(5).toString(), row.getLong(1));
              }
              checksum += hash(dynamic.toString());
              break;
            case "YEAR_DATE":
              checksum += DateTimeUtils.extractFromDate(TimeUnitRange.YEAR, row.getInt(3));
              break;
            case "FLOOR_MONTH":
              var floor =
                  TimestampData.fromEpochMillis(
                      DateTimeUtils.unixTimestampFloor(
                          TimeUnitRange.MONTH, row.getTimestamp(4, 9).getMillisecond()));
              checksum += floor.getMillisecond() + floor.getNanoOfMillisecond();
              break;
            case "ADD_MONTH":
              var ts = row.getTimestamp(4, 9);
              var sum =
                  TimestampData.fromEpochMillis(
                      DateTimeUtils.addMonths(ts.getMillisecond(), 1), ts.getNanoOfMillisecond());
              checksum += sum.getMillisecond() + sum.getNanoOfMillisecond();
              break;
            case "GREATEST_TIMESTAMP":
              var first = row.getTimestamp(4, 9);
              var second = row.getTimestamp(4, 9);
              var maximum = first.compareTo(second) >= 0 ? first : second;
              checksum += maximum.getMillisecond() + maximum.getNanoOfMillisecond();
              break;
            default:
              throw new AssertionError(name);
          }
        }
        consumed = checksum;
        System.out.printf(
            Locale.ROOT,
            "%s,flink,%d,%d,%d,%s,%.9f,%d,%d%n",
            name,
            bytes,
            count,
            trial,
            trial < warmups,
            (System.nanoTime() - timer) / 1e9,
            checksum,
            urlCardinality);
      }
    }
  }

  private static long hash(String value) {
    if (value == null) return -1;
    return hash(value.getBytes(StandardCharsets.UTF_8));
  }

  private static long hash(byte[] value) {
    long hash = 0;
    for (byte b : value) hash = hash * 31 + (b & 255);
    return hash;
  }
}
