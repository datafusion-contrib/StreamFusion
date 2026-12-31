> [!NOTE]
> This project is not part of Apache Flink or Apache DataFusion.

# StreamFusion

[![CI](https://github.com/datafusion-contrib/StreamFusion/actions/workflows/ci.yml/badge.svg)](https://github.com/datafusion-contrib/StreamFusion/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/tech.streamfusion/streamfusion-loader.svg?label=Maven%20Central)](https://central.sonatype.com/artifact/tech.streamfusion/streamfusion-loader)
[![Discord](https://img.shields.io/badge/Discord-join-5865F2?logo=discord&logoColor=white)](https://discord.gg/BsUVHZpZaP)
[![Slack](https://img.shields.io/badge/Slack-join-4A154B?logo=slack&logoColor=white)](https://join.slack.com/t/streamfusion/shared_invite/zt-49ckmlwmo-6DIjwC1vwJ3qjWmtTHId0A)

StreamFusion is an OSS Flink SQL accelerator built on top of Apache DataFusion as an engine.
Data is handled as arrow batches internally, with Flink's existing code managing deployment,
state, and communication.

StreamFusion accelerates both batch and streaming workloads, and can achieve 2x better
performance than stock Flink on Nexmark benchmarks for streaming or TPC-DS for batch.

Just throw the appropriate StreamFusion jars on the Flink classpath, set your configuration
flags to enable it, and get started! See our [documentation](https://streamfusion.tech/) for
more details.

## Supported connectors

StreamFusion works with any existing Flink source or sink. Native acceleration is available for
the following connectors.

- Kafka
- Iceberg
- Paimon
- Doris
- Fluss
- Delta Lake
- Hudi
- Parquet
- ORC
