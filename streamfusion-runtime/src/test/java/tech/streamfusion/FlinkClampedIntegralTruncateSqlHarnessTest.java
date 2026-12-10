package tech.streamfusion;

import java.util.List;
import org.junit.jupiter.api.Test;

class FlinkClampedIntegralTruncateSqlHarnessTest extends FlinkClampedIntegralRoundingSqlHarness {
  @Override
  String function() {
    return "TRUNCATE";
  }

  @Override
  List<String> inputTypes() {
    return List.of("INT", "BIGINT");
  }

  @Test
  void runtimePositionCanReachTheFullPositiveIntLimit() throws Exception {
    String position = "GREATEST(-38,CASE WHEN id=0 THEN 2147483647 ELSE id-2500 END)";
    String query = "SELECT id,TRUNCATE(n," + position + ") FROM src";
    for (String type : inputTypes()) {
      FlinkIntegralEpochSqlHarnessTest.verify(type, true, "UTC", query, true);
    }
  }
}
