package tech.streamfusion.planner.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.factories.DynamicTableFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PaimonDynamicOptionsTest {
  @ParameterizedTest
  @ValueSource(strings = {"*.*.*", "*.*.sink", "cat.db.sink"})
  void dynamicOptionsMatchTheInstalledStockFactory(String selector) throws Exception {
    ObjectIdentifier id = ObjectIdentifier.of("cat", "db", "sink");
    Map<String, String> all = new HashMap<>();
    all.put("write-buffer-size", "16mb");
    all.put("paimon." + selector + ".sink.parallelism", "3");
    all.put("table.dynamic.option." + selector + ".write-buffer-size", "8mb");
    all.put("table.dynamic.option." + selector + ".file.format", "parquet");
    all.put("table.dynamic.option.*.*.other.write-buffer-size", "64mb");
    all.put("unrelated.job.setting", "keep-stock-policy");

    Map<String, String> actual = PaimonDynamicOptions.forTable(all, id);
    assertEquals(stockOptions(all, id), actual);
    assertEquals("3", actual.get("sink.parallelism"));
    boolean additional =
        Arrays.stream(FlinkConnectorOptions.class.getFields())
            .anyMatch(field -> field.getName().equals("TABLE_DYNAMIC_OPTION_PREFIX_ANT"));
    assertEquals(additional ? "8mb" : "16mb", actual.get("write-buffer-size"));
    assertEquals(additional ? "parquet" : null, actual.get("file.format"));
    assertEquals("keep-stock-policy", actual.get("unrelated.job.setting"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"paimon.", "table.dynamic.option."})
  void conflictingSelectorsRetainTheStockResolutionOrder(String prefix) throws Exception {
    ObjectIdentifier id = ObjectIdentifier.of("cat", "db", "sink");
    Map<String, String> all = new HashMap<>();
    all.put("write-buffer-size", "16mb");
    all.put(prefix + "*.*.*.write-buffer-size", "8mb");
    all.put(prefix + "cat.db.sink.write-buffer-size", "32mb");
    all.put(prefix + "other.db.sink.write-buffer-size", "64mb");
    assertEquals(stockOptions(all, id), PaimonDynamicOptions.forTable(all, id));
  }

  @SuppressWarnings("unchecked")
  private static Map<String, String> stockOptions(
      Map<String, String> all, ObjectIdentifier identifier) throws Exception {
    var config = TableConfig.getDefault();
    all.forEach((key, value) -> config.getConfiguration().setString(key, value));
    var context =
        new FactoryUtil.DefaultDynamicTableContext(
            identifier,
            null,
            Map.of(),
            config,
            PaimonDynamicOptionsTest.class.getClassLoader(),
            true);
    var method =
        Class.forName("org.apache.paimon.flink.AbstractFlinkTableFactory")
            .getDeclaredMethod("getDynamicConfigOptions", DynamicTableFactory.Context.class);
    method.setAccessible(true);
    return (Map<String, String>) method.invoke(null, context);
  }
}
