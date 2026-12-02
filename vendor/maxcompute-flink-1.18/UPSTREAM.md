# MaxCompute connector for Flink 1.18.1

The Java sources, Flink 1.18 shims, resources and legal files come from the
MaxCompute connector for Apache Flink. The upstream Flink 1.18.1 port pins
commit `1fa7a13d2001c4daf4e0fc71bf53b7e0c1ffc236`. Its base includes Alibaba's
mailbox progress fix for coordinated INSERT. The connector uses the released
MaxCompute SDK `0.61.2-public` and upstream's shading rules.
[Upstream source](https://github.com/jordepic/maxcompute-connector-for-apache-flink/tree/1fa7a13d2001c4daf4e0fc71bf53b7e0c1ffc236)

The local build limits bounded file-cache commit acknowledgements to the
writers that submitted each session so finished peers cannot trigger a Flink
task restart. Bounded end-of-input events account for peers without data.
The coordinator retries commits against the original session before allocating a
replacement. A replacement commits only after every original writer replays.

StreamFusion builds the connector and its adapter as separate JARs. The local
Maven coordinates identify this build inside the StreamFusion reactor. Once
Alibaba publishes a Flink 1.18.1 artifact with equivalent bounded commit
behavior and it passes the pinned emulator suite in both modes, switch the
adapter and release build to that artifact and remove this directory.
