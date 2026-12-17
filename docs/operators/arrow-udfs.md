# Arrow UDF callbacks

Register the Java function as an ordinary Flink UDF and implement its optional StreamFusion
interface. Keep the regular Flink callbacks for plans that use row execution.

| Interface | Supported Arrow path |
|---|---|
| `ArrowScalarFunction` | Direct scalar calls write one result per input row. |
| `ArrowTableFunction` | Synchronous INNER and LEFT lateral calls with direct column arguments emit rows and their input row indices. |
| `ArrowAggregateFunction` | Append-only grouped calls with one unfiltered, non-DISTINCT aggregate and mini-batching disabled can prepare Arrow arguments before evaluating each keyed accumulator. |
| `ArrowProcessTableFunction` | Flink 2.2 process table calls receive one input table's Arrow batch at a time. The row evaluator preserves Flink state, timers, changelogs, and late-row handling. |

Set `streamfusion.udf.batch.enabled=false` to use the regular callbacks. Vectors are borrowed for
one call. A Java callback can pass them to Rust in one JNI call. See the
[Rust implementation](https://github.com/datafusion-contrib/StreamFusion/blob/main/native/bridge/examples/arrow_scalar_udf.rs)
and [Java wrapper](https://github.com/datafusion-contrib/StreamFusion/blob/main/dev/arrow-udf-example/RustArrowScalar.java).
Build the example with `cargo build -p streamfusion-bridge --example arrow_scalar_udf --release`
from `native/`, and put the resulting library on the TaskManagers' `java.library.path`.
