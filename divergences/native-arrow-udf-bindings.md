# Native Arrow UDF bindings

Arroyo resolves UDFs by name through its Rust registry and supports both local implementations
and loadable libraries. StreamFusion initially uses compiled-in Rust implementations. Flink's
catalog remains responsible for SQL types and identifies the optional Rust implementation by a
versioned ID. The task has both the native binding and the released Flink execution path available
during planning.

The native Calc calls a registered scalar kernel on its argument arrays. Table kernels return
parent indices alongside the results so the correlate can preserve input order, LEFT null
extension and changelog tags. Keyed kernels reuse the native operator key-group snapshot
handover. They evaluate rows and timers in Rust, while Flink supplies watermarks, checkpoint
barriers and state redistribution.
