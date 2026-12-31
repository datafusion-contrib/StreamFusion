> [!NOTE]
> This project is not part of Apache Flink or Apache DataFusion.

# StreamFusion

[![CI](https://github.com/datafusion-contrib/StreamFusion/actions/workflows/ci.yml/badge.svg)](https://github.com/datafusion-contrib/StreamFusion/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/tech.streamfusion/streamfusion-loader.svg?label=Maven%20Central)](https://central.sonatype.com/artifact/tech.streamfusion/streamfusion-loader)
[![Discord](https://img.shields.io/badge/Discord-join-5865F2?logo=discord&logoColor=white)](https://discord.gg/BsUVHZpZaP)
[![Slack](https://img.shields.io/badge/Slack-join-4A154B?logo=slack&logoColor=white)](https://join.slack.com/t/streamfusion/shared_invite/zt-49ckmlwmo-6DIjwC1vwJ3qjWmtTHId0A)

StreamFusion is an OSS Flink SQL accelerator built on top of Apache DataFusion as an engine.
Data is handled as arrow batches internally, with Flink's existing code managing deployment,
state, and communication. StreamFusion produces byte-identical results to stock Flink for
deterministic queries. We verify correctness with our own unit tests and upstream Flink SQL tests.

StreamFusion accelerates both batch and streaming workloads, and can achieve **2x** better
performance than stock Flink on Nexmark benchmarks for streaming or TPC-DS for batch.

Just throw the appropriate StreamFusion jars on the Flink classpath, set your configuration
flags to enable it, and get started! See our [documentation](https://streamfusion.tech/) for
more details.

## Production users

We are actively working toward a production deployment at a $100 billion Chinese company.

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

## StreamFusion Quickstart

**Local.** Set `FLINK_HOME` to your Flink 2.2.1 installation, then download both JARs into `lib`.
The release supports Linux x86-64 and macOS on Apple Silicon.

```sh
version=0.1.0-rc5
maven=https://repo.maven.apache.org/maven2/tech/streamfusion
curl -fL "$maven/streamfusion-loader/$version/streamfusion-loader-$version.jar" \
  -o "$FLINK_HOME/lib/00-streamfusion-loader.jar"
curl -fL "$maven/streamfusion-core/$version/streamfusion-core-$version-runtime.jar" \
  -o "$FLINK_HOME/lib/streamfusion-core.jar"
```

**Kubernetes.** Replace the example image name with one in your registry, then build and push it.

```sh
docker buildx build --platform linux/amd64 --push -t registry.example.com/streamfusion-flink:2.2.1 - <<'DOCKERFILE'
FROM flink:2.2.1-scala_2.12-java17
ARG VERSION=0.1.0-rc5
ARG MAVEN=https://repo.maven.apache.org/maven2/tech/streamfusion
ADD --chmod=644 ${MAVEN}/streamfusion-loader/${VERSION}/streamfusion-loader-${VERSION}.jar /opt/flink/lib/00-streamfusion-loader.jar
ADD --chmod=644 ${MAVEN}/streamfusion-core/${VERSION}/streamfusion-core-${VERSION}-runtime.jar /opt/flink/lib/streamfusion-core.jar
ENV GLIBC_TUNABLES=glibc.rtld.optional_static_tls=131072 ROCKSDB_MUSL_LIBC=false
DOCKERFILE
```

Use that image as `spec.image` with the Flink Kubernetes Operator or as
`kubernetes.container.image.ref` with native Kubernetes. For optional connector JARs, see the
[deployment guide](https://streamfusion.tech/deployment/).

## Contributing

We welcome all contributions and aim to move quickly. We value well-tested AI-written code
that follows the [repository guidelines](CLAUDE.md).
