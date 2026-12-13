package tech.streamfusion.planner.stream;

import java.util.Map;
import java.util.regex.Pattern;
import org.apache.calcite.rel.RelNode;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.options.OptionsUtils;

/**
 * Paimon lets a job override table options from the Flink configuration with keys of the form
 * {@code paimon.<catalog>.<database>.<table>.<option>}, each segment optionally {@code *}. The
 * installed runtime can declare an additional prefix. The native sink resolves those same prefixes
 * so its table copy carries exactly the options the stock sink would have seen.
 */
final class PaimonDynamicOptions {
  private PaimonDynamicOptions() {}

  static Map<String, String> forTable(RelNode rel, ObjectIdentifier identifier) {
    Map<String, String> all = ShortcutUtils.unwrapTableConfig(rel).getConfiguration().toMap();
    return forTable(all, identifier);
  }

  static Map<String, String> forTable(Map<String, String> all, ObjectIdentifier identifier) {
    String tableName =
        new Identifier(identifier.getDatabaseName(), identifier.getObjectName()).getTableName();
    Pattern pattern =
        Pattern.compile(
            String.format(
                "(%s)(%s|\\*)\\.(%s|\\*)\\.(%s|\\*)\\.(.+)",
                prefixes(),
                Pattern.quote(identifier.getCatalogName()),
                Pattern.quote(identifier.getDatabaseName()),
                Pattern.quote(tableName)));
    return OptionsUtils.convertToDynamicTableProperties(all, "", pattern, 5);
  }

  private static String prefixes() {
    String standard = FlinkConnectorOptions.TABLE_DYNAMIC_OPTION_PREFIX;
    try {
      String additional =
          (String)
              FlinkConnectorOptions.class.getField("TABLE_DYNAMIC_OPTION_PREFIX_ANT").get(null);
      return standard + "|" + additional;
    } catch (NoSuchFieldException publicRuntime) {
      return standard;
    } catch (ReflectiveOperationException incompatible) {
      throw new IllegalArgumentException("Cannot inspect Paimon dynamic option prefixes");
    }
  }
}
