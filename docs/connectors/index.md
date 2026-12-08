# Connectors

[Alibaba MaxCompute](maxcompute.md) has an experimental Java Arrow source and Storage API sink
for Flink 1.18.1.

[Apache Doris](doris.md) has an optional experimental adapter for Flight/Thrift Arrow reads, including experimental incremental scans,
and Arrow Stream Load writes, with the released connector retaining enumeration and
transaction handling. Its validation is in progress; see its coverage page for fallback boundaries.

**[Kafka](kafka.md)** is the only connector StreamFusion considers production-grade today, across
the native [formats](#formats) listed below. It's covered in depth in this section.

[Parquet](parquet.md) and [ORC](orc.md) (stock Flink filesystem reads plus native sink encoding to any filesystem Flink
supports), [Delta Lake](delta.md) (path-based append and merge-on-read sinks), and
[Apache Paimon](paimon.md) (streaming sources and append-only and primary-key table sinks, including fixed, dynamic,
and postpone buckets, with Paimon's own compaction)
also have native paths, but they have not seen the same production hardening as Kafka — treat them
as experimental.

[Apache Iceberg](iceberg.md) has native Parquet reads and writes for admitted batch and streaming
SQL jobs on Flink 2.2. Iceberg Java retains snapshot planning, file and partition policy, and commits.

[Apache Hudi](hudi.md) has experimental bounded/continuous COW and MOR Parquet sources and
immutable append/MOR primary-key sinks on Flink 1.18,
retaining Hudi's Java file planning and storage I/O while emitting Arrow batches.

[Apache Fluss](fluss.md) is an experimental Java Arrow transport for append-only and primary-key
log reads and append-only production, enabled by default when installed. Its connector-owned Rust
helper handles scalar bucket-key routing and batch statistics. Primary-key writes stay on Flink.

## Formats

A format decodes or encodes the bytes on the wire; it's independent of which connector carries
them (though not every connector supports every format — see each connector's page). StreamFusion
ships a native implementation for:

- [JSON](formats/json.md)
- [CSV](formats/csv.md)
- [Avro](formats/avro.md)
- [Avro Confluent](formats/avro-confluent.md) (schema-registry-backed Avro)
- [Protobuf](formats/protobuf.md)
- [Raw](formats/raw.md) (the single-column passthrough format)
- [CDC JSON](formats/cdc-json.md) (Debezium, OGG, Maxwell, and Canal's changelog envelopes)

Each optional format is its own `streamfusion-*` Maven artifact and native library, mirroring
Flink's own connector/format module split — installing a format you don't use never pulls its
native code into a connector you do, and each library exports only its own class's native entry
points, so the JVM binds every core method to the core library alone. A missing format module is always a normal planner fallback
to Flink's own decode/encode path, never a linkage failure. See [Deployment](../deployment.md) for
which JARs a given connector+format combination needs.
