package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.ArgumentTrait;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import tech.streamfusion.udf.RustUdf;

class RustProcessTableFunctionSqlTest {
  @Test
  void runningTotalRestoresRustStateThroughRepeatedRecovery() throws Exception {
    var values = new ArrayList<Row>();
    for (int value = 1; value <= 24; value++) values.add(Row.of(value % 3, value));
    var schema =
        Schema.newBuilder().column("k", DataTypes.INT()).column("v", DataTypes.INT()).build();
    try (var recovery =
        new PortableSqlRecovery(
                "hashmap",
                values,
                Types.ROW_NAMED(new String[] {"k", "v"}, Types.INT, Types.INT),
                schema,
                false,
                8,
                16)
            .withExecutionMetrics()) {
      RunningTotal.calls.set(0);
      var comparison =
          NativeFailureParity.runRecovery(
              () -> register(recovery.uninterrupted()),
              () -> register(recovery.get()),
              "SELECT * FROM running_total(TABLE recovery_input PARTITION BY k)");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      recovery.verifyRepeatedRecovery();
      RecoveryExecutionMetrics.assertConsumed(
          recovery.nativeExecution(), "NativeProcessTableFunction");
      assertEquals(values.size(), RunningTotal.calls.get(), comparison.nativeRun().plan());
    }
  }

  @Test
  void firesRustNamedTimersAndEmitsTimerRowtime() throws Exception {
    TimerTotal.calls.set(0);
    try (var metrics = new RecoveryExecutionMetrics()) {
      var comparison =
          NativeFailureParity.run(
              () -> {
                var env = metrics.environment(new Configuration(), 1, 0);
                var table = StreamTableEnvironment.create(env);
                var epoch = LocalDateTime.ofEpochSecond(0, 0, ZoneOffset.UTC);
                var records =
                    env.fromCollection(
                            List.of(
                                Row.of(1, 3, epoch.plusNanos(100_000_000)),
                                Row.of(2, 8, epoch.plusNanos(100_000_000)),
                                Row.of(1, 4, epoch.plusNanos(105_000_000))),
                            Types.ROW_NAMED(
                                new String[] {"k", "v", "ts"},
                                Types.INT,
                                Types.INT,
                                Types.LOCAL_DATE_TIME))
                        .assignTimestampsAndWatermarks(
                            WatermarkStrategy.<Row>forMonotonousTimestamps()
                                .withTimestampAssigner(
                                    (row, previous) ->
                                        row.<LocalDateTime>getFieldAs(2)
                                            .toInstant(ZoneOffset.UTC)
                                            .toEpochMilli()));
                table.createTemporaryView(
                    "timed",
                    records,
                    Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .column("ts", DataTypes.TIMESTAMP(3))
                        .watermark("ts", "SOURCE_WATERMARK()")
                        .build());
                table.createTemporarySystemFunction("timer_total", TimerTotal.class);
                return table;
              },
              "SELECT * FROM timer_total(input => TABLE timed PARTITION BY k, on_time =>"
                  + " DESCRIPTOR(ts))");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(2, comparison.nativeRun().rows().size());
      assertEquals(3, TimerTotal.calls.get(), comparison.nativeRun().plan());
    }
  }

  @Test
  void restoresPendingRustTimersAfterRepeatedRecovery() throws Exception {
    var values = new ArrayList<Row>();
    var start = LocalDateTime.ofEpochSecond(0, 100_000_000, ZoneOffset.UTC);
    for (int value = 1; value <= 24; value++) {
      values.add(Row.of(value % 3, value, start.plusNanos(value * 1_000_000L)));
    }
    var schema =
        Schema.newBuilder()
            .column("k", DataTypes.INT())
            .column("v", DataTypes.INT())
            .column("ts", DataTypes.TIMESTAMP(3))
            .watermark("ts", "SOURCE_WATERMARK()")
            .build();
    try (var recovery =
        new PortableSqlRecovery(
                "hashmap",
                values,
                Types.ROW_NAMED(
                    new String[] {"k", "v", "ts"}, Types.INT, Types.INT, Types.LOCAL_DATE_TIME),
                schema,
                false,
                8,
                16)
            .withWatermarks(java.util.Map.of(5, 100L))
            .withExecutionMetrics()) {
      TimerTotal.calls.set(0);
      var comparison =
          NativeFailureParity.runRecovery(
              () -> registerTimer(recovery.uninterrupted()),
              () -> registerTimer(recovery.get()),
              "SELECT * FROM timer_total(input => TABLE recovery_input PARTITION BY k, "
                  + "on_time => DESCRIPTOR(ts))");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(3, comparison.nativeRun().rows().size());
      recovery.verifyRepeatedRecovery();
      RecoveryExecutionMetrics.assertConsumed(
          recovery.nativeExecution(), "NativeProcessTableFunction");
      assertEquals(values.size(), TimerTotal.calls.get(), comparison.nativeRun().plan());
    }
  }

  private static TableEnvironment registerTimer(TableEnvironment table) {
    table.createTemporarySystemFunction("timer_total", TimerTotal.class);
    return table;
  }

  private static TableEnvironment register(TableEnvironment table) {
    table.createTemporarySystemFunction("running_total", RunningTotal.class);
    return table;
  }

  public static class RunningTotal extends ProcessTableFunction<Long> implements RustUdf {
    static final AtomicInteger calls = new AtomicInteger();

    public static class Total {
      public long value;
    }

    public void eval(
        @StateHint(name = "total") Total total,
        @ArgumentHint(value = ArgumentTrait.SET_SEMANTIC_TABLE, name = "input") Row input) {
      calls.incrementAndGet();
      Integer value = input.getFieldAs(1);
      total.value += value == null ? 0 : value;
      collect(total.value);
    }

    @Override
    public String rustFunctionId() {
      return "streamfusion.examples.running-total.v1";
    }
  }

  public static class TimerTotal extends ProcessTableFunction<Long> implements RustUdf {
    static final AtomicInteger calls = new AtomicInteger();

    public void eval(
        Context context,
        @StateHint(name = "total") RunningTotal.Total total,
        @ArgumentHint(value = ArgumentTrait.SET_SEMANTIC_TABLE, name = "input") Row input) {
      calls.incrementAndGet();
      Integer value = input.getFieldAs(1);
      total.value += value == null ? 0 : value;
      var time = context.timeContext(Long.class);
      time.registerOnTime("emit", time.time() + 10);
    }

    public void onTimer(OnTimerContext context, RunningTotal.Total total) {
      collect(total.value);
      context.clearState("total");
    }

    @Override
    public String rustFunctionId() {
      return "streamfusion.examples.timer-total.v1";
    }
  }
}
