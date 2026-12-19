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

A local release-build run over 250,000 rows per job used JDK 17, parallelism one, two
warmups and three alternating measured trials. With both transposes included, the median was
0.124 s on Flink and 0.196 s on the Arrow path for row semantics, and 0.244 s and 0.269 s for
keyed set semantics. These measurements establish JVM UDF coverage costs for these jobs.

See [Arrow UDF callbacks](arrow-udfs.md) for the opt-in batch interface.

A registered Rust implementation can run a single-input, append-only keyed process table function
with native state and optional event-time timers. The Rust runner receives Arrow batches and fires
due timers before the operator forwards the watermark. Flink coordinates checkpoints and recovery
using the native runner's key-group snapshots. Call shapes outside the registered Rust signature
continue through the JVM operator. See [Rust implementation admission](arrow-udfs.md#rust-implementations).
