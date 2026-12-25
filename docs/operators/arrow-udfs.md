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
[Rust implementation](https://github.com/datafusion-contrib/StreamFusion/blob/main/dev/arrow-udf-example/arrow_scalar_udf.rs)
and [Java wrapper](https://github.com/datafusion-contrib/StreamFusion/blob/main/dev/arrow-udf-example/RustArrowScalar.java).
From `dev/arrow-udf-example`, run `cargo build --release` and put the library from
`target/release` on the TaskManagers' `java.library.path`.

## Rust implementations

A Flink UDF can also implement `tech.streamfusion.udf.RustUdf` and return a versioned
`rustFunctionId()`. Register the Flink function normally and provide its ordinary Flink
callbacks. The native engine binds a matching Rust implementation by ID, function kind and
signature. Calls without a matching binding use the existing Flink evaluation path. The
`streamfusion.udf.batch.enabled` switch controls the Java Arrow callbacks.

For example, a Flink integer scalar function can return
`streamfusion.examples.toggle-int.v1` from `rustFunctionId()` and return
`value == null ? null : value ^ 1` from `eval(Integer value)`. The native Calc passes the
argument as a Rust Arrow array and receives a Rust Arrow array. Each compiled-in
implementation belongs in the corresponding registry in `native/engine/src/udf`.
Use the same StreamFusion engine build on the planner and workers.

The `streamfusion.examples.add-int.v1` scalar example accepts two nullable `INT` arguments and
returns `NULL` if either argument is `NULL`; otherwise it uses Java-compatible wrapping `INT`
addition. Its regular Java `eval(Integer, Integer)` remains the fallback implementation.

| Function | Native scope | Example ID |
|---|---|---|
| Scalar | Deterministic calls with a registered argument and result signature in a native Calc | `streamfusion.examples.toggle-int.v1`, `streamfusion.examples.add-int.v1` |
| Table | Synchronous INNER or LEFT lateral calls with direct column arguments, INT output fields, and no residual join predicate | `streamfusion.examples.fanout-int.v1` |
| Aggregate | One append-only, unfiltered, non-DISTINCT grouped aggregate with an INT key, one INT argument, a BIGINT result, and mini-batching and state TTL disabled | `streamfusion.examples.sum-int.v1` |
| Process table | Flink 2.2 append-only set semantics with one INT partition key, one INT value, one BIGINT result, and optional millisecond event time. Additional inputs, SQL ordering, pass-through columns, and TTL use the existing Flink path. | `streamfusion.examples.running-total.v1`, `streamfusion.examples.timer-total.v1` |

Rust evaluation uses the Arrow arrays already imported by the operator. The UDF call
itself uses Rust dispatch, including reads and writes of keyed state and event-time timer
callbacks. The Flink operator still imports and exports data at its Java/Rust boundary.

A keyed Rust UDF can store named state values and register named event-time timers under
the active key. Flink coordinates checkpointing and redistributes key-group snapshots on
restore. The snapshots carry the Rust function ID and schema version. Restoring the Rust
state requires the corresponding Rust implementation.
