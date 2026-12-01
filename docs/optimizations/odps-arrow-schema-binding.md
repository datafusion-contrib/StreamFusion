# Bind MaxCompute Arrow schemas outside the batch loop

The MaxCompute SDK and StreamFusion use separate Arrow Java namespaces. The source resolves the
requested columns to SDK vector ordinals and validates the wire layout on the first batch of each
distinct schema. The sink resolves output ordinals and its wire layout once per writer session.
Subsequent batches reuse those bindings and retain the corresponding value, offset and validity
buffers. A change in wire schema triggers a new bind before the source borrows buffers.

A JDK 17 Flight Recorder diagnostic used a 32,768-row emulator fixture with a projected
`BIGINT, STRING` calculation and an append-only Storage API sink. Before caching, 18 allocation
samples and three CPU samples in source fetches passed through Arrow schema JSON. After caching,
one allocation sample passed through JSON at schema bind and no source fetch CPU samples did.
The writer profile placed schema work in writer initialization. These sample counts describe
allocation and CPU stacks in the diagnostic run.

## Release-mode read and write profile

Five timed trials per route used the same 32,768 rows, one Flink subtask, and two warmup
trials per route. The query projected two of three source columns, added one to the ID and
wrote an append-only table. Each trial used a fresh target and checked the resulting row
count. The measurements include SQL submission, the local Flink job, and service I/O. The
host was an Apple M4 with JDK 17 and a release-mode Rust library. Docker ran the pinned
Linux AMD64 emulator locally.

| Route | Median | Trial range |
| --- | ---: | ---: |
| Stock Flink | 4.005 s | 3.839–4.226 s |
| StreamFusion calculation with stock ODPS perimeters | 4.042 s | 3.962–4.343 s |
| StreamFusion with Arrow ODPS perimeters | 3.987 s | 3.920–4.291 s |

The ranges overlap. This fixture did not establish an end-to-end speedup.

Separate Flight Recorder trials recorded 43 allocation samples and two CPU samples on
StreamFusion's row/Arrow transpose stacks with stock perimeters. The native perimeter run
recorded no samples on those stacks or the stock Arrow row writer. Native source and sink
write frames appeared in 11 and 13 allocation samples respectively. Arrow schema JSON
appeared in none of the three release profiles. The timings excluded these profiling trials.

Run the benchmark locally using a fresh loopback emulator from the connector's
[verification setup](../connectors/odps.md#emulator-verification).

```sh
mvn -Pflink-1.18,odps,bench,benchmarks -pl streamfusion-odps -am test \
  -Dtest=OdpsReadWriteBenchmark -Dsurefire.failIfNoSpecifiedTests=false \
  -Demulator.endpoint=http://127.0.0.1:8080
```

## File-cached Tunnel profile

A separate Flight Recorder trial per route used the same query with coordinated file caching.
With stock perimeters, 36 allocation samples crossed the Arrow-to-row bridge and 50 crossed
the row-to-Arrow bridge. Neither bridge appeared with native ODPS perimeters. The native
cache's Arrow IPC serializer appeared in three allocation samples and one CPU sample.
Flink's row cache serializer appeared in one allocation sample with stock perimeters
and two in stock Flink. The run checked the output row count and the native file-cache plan.
The upstream suite was running concurrently, so this probe provides stack evidence only.
A standalone JVM check also found two idle partition-creation workers left after a grouped
file-cache job. The Arrow adapter now closes those workers on teardown. The same
test completed and its JVM exited after the change.

To reproduce the profiling trials, add these flags to the benchmark command and point
the paths to writable scratch directories.

```sh
-Dodps.benchmark.samples=0 -Dodps.benchmark.warmups=0 \
  -Dodps.benchmark.profiles=/tmp/odps-profiles \
  -Dodps.benchmark.file-cache=/tmp/odps-cache
```

## Tunnel partition routing

The Tunnel router compares adjacent partition keys directly in Arrow's validity, offset
and value buffers. It builds a partition string once per equal-key run. A batch with one
run forwards its original buffers without allocating the route array or calling Rust to gather.

A JDK 17 Flight Recorder probe exercised 1,500 batches of 1,024 rows with a repeated UTF-8
partition key after 250 warmup batches. The original router recorded 1,123 allocation samples
and 28 CPU samples on grouping stacks. With the direct comparison it recorded two allocation
samples and three CPU samples. Both versions verified the same partition and original vectors
for every batch. This probe isolated grouping from Flink and service I/O.

## Checkpointed upsert profile

Two small JDK 17 Flight Recorder runs exercised checkpointed Arrow upserts against the emulator,
including grouped partitions, a Flink DELETE and a lost commit response. The staged sink stacks
contained three to six SDK Arrow writer allocation samples and zero samples in the row writer or
StreamFusion's row/Arrow conversion. Both SQL plans assert the native source and sink and check
for the absence of conversion operators.

SDK client initialization accounted for most sampled allocations on the checkpointed path.
Partition writers and committers now open the client on their first nonempty batch or commit.
This avoids client setup on idle subtasks. The short correctness runs provide stack evidence.

## Shared batch upsert profile

A JDK 17 Flight Recorder run covered the static and dynamic partition fixtures with two
bucket writers, a blocking commit-manifest exchange and a lost commit response. The
sink and coordinator stacks contained 17 allocation and two CPU samples. Nine allocation
samples included the SDK Arrow writer. The runtime recorded no row/Arrow transpose stacks.
The planner still resolved the stock scan's metadata while explaining the native source.
This short correctness workload provides stack evidence.

## Shared streaming upsert profile

A short JDK 17 Flight Recorder run covered two-bucket writes, periodic checkpoints,
and a writer restart after earlier commits had published rows. The shared path
appeared in 323 allocation and nine CPU samples. SDK Arrow writing appeared in 132
allocation samples, and reservation of the next checkpoint session appeared in 86.
No writer or coordinator stack included a row/Arrow transpose. The periodic-input
fixture maps a Flink sequence to rows before the ODPS sink.
These counts describe sampled stacks in a correctness run.

## Dynamic partition session profile

A JDK 17 Flight Recorder run covered the static and dynamic checkpoint fixtures,
including a delayed Storage session reply and a writer restart. The source reader
appeared in seven allocation samples and one CPU sample. The staged Arrow writer
appeared in 332 allocation samples and eight CPU samples across both paths. Six
allocation samples and thirteen thread parks included the writer's session RPC.
The session RPC only runs when the writer opens a partition stream. Neither the
native source nor the shared sink stacks included a row/Arrow transpose. The two
paced recovery inputs use a Flink row source before the Arrow sink. The profile
includes fault-injection delays and measures sampled stacks during correctness tests.

A separate release-build comparison used 32,768 rows across four dynamic partitions,
two Flink subtasks, and aligned checkpoints every 700 ms. The query read two data
columns and one partition column from ODPS, added one to the ID, and upserted into
a primary-key table. Each trial used a fresh target and checked 8,192 rows in each
partition. The same job ran with stock Flink, the previous StreamFusion planner
with the stock ODPS sink, and native Arrow throughout. The trials alternated route
order after one warmup per route. They include SQL submission and service I/O on an
Apple M4, JDK 17, and the pinned Linux AMD64 emulator.

| Route | Median | Trial range |
| --- | ---: | ---: |
| Stock Flink | 30.285 s | 29.927–30.526 s |
| Previous StreamFusion planner | 30.242 s | 29.894–31.061 s |
| Shared Arrow Storage sessions | 11.264 s | 11.236–11.270 s |

The separate profiles recorded 16 Tunnel session-close monitor waits in each
baseline. In the previous StreamFusion plan, 19 allocation and two CPU samples
included a row/Arrow transpose. The native profile recorded 61 source and 22 staged
Arrow writer allocation samples. No row/Arrow transpose appeared in those stacks.
The writer parked twice on the session RPC. These are sampled stacks from the
emulator, where the baseline waits include the legacy SDK's session shutdown.

## Unaligned checkpoint profile

A release-build run used 16,384 rows across four dynamic partitions, two Flink
subtasks and a 700 ms checkpoint interval. The same projected ODPS query added one
to each key and upserted into a fresh target. It verified 4,096 rows in each
partition after every completed job. Three measured trials alternated route order
after one warmup per route. The timings include SQL submission and service I/O on
an Apple M4, JDK 17 and the pinned Linux AMD64 emulator.

| Route | Median | Trial range |
| --- | ---: | ---: |
| Stock Flink, aligned | 24.614 s | 24.480–24.765 s |
| StreamFusion Arrow, aligned | 5.849 s | 5.832–5.903 s |
| StreamFusion Arrow, unaligned | 5.873 s | 5.860–5.890 s |

The released connector aborted the forced-unaligned stock trials at its first
checkpoint. The previous StreamFusion route, using the native source and that
connector's sink, also failed its bounded release check. The aligned native and
unaligned native timing ranges overlap.

A separate recording in a fresh JVM for the unaligned Arrow job found 52 source
allocation samples, 31 staged Arrow writer samples, 10 Arrow IPC exchange samples,
and four Flink channel-state samples. No row/Arrow transposes appeared in the
recording or the submitted job graph.
