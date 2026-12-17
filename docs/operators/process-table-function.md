# Process table functions

**Status: Partial on Flink 2.2.** StreamFusion can keep JVM `ProcessTableFunction` calls in an
Arrow pipeline when input and output fields use supported JVM scalar types. The operator reads
Arrow batches, invokes the ordinary Flink callback per row, and batches the emitted results.
Flink still owns keyed state, timer callbacks, and changelog semantics.

Supported calls include row and set semantics, multiple keyed inputs, event-time timeouts, and
updates. Uncovered field shapes retain Flink execution. Set
`streamfusion.operator.processTableFunction.enabled=false` to select Flink explicitly. Flink 1.18
predates this API.

The upstream suite verifies the unchanged Flink semantic and savepoint assertions. See
[upstream Flink suite](../upstream-flink-suite.md#process-table-functions).

See [Arrow UDF callbacks](arrow-udfs.md) for the opt-in batch interface.
