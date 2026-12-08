package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import tech.streamfusion.maxcompute.MaxComputeTransactionalUpsertSink.StagedPartition;

class MaxComputeCheckpointManifestTest {
  @Test
  void waitsForWritersThatSkippedAnAbortedCheckpoint() throws Exception {
    var sink = sink();
    var manifestSink = new MaxComputeStreamingUpsertManifests(sink, 2);
    var writer = manifestSink.new Writer(0);
    var serializer = sink.getCommittableSerializer();
    var oldA = new StagedPartition("", "old", List.of("a"), List.of(1L));
    var oldB = new StagedPartition("", "old", List.of("b"), List.of(1L));
    var newer = new StagedPartition("", "later", List.of("a"), List.of(1L));

    writer.write(MaxComputeStreamingUpsertManifests.manifest(0, 0, 1, List.of(oldA), serializer), null);
    writer.write(MaxComputeStreamingUpsertManifests.manifest(0, 1, 2, List.of(newer), serializer), null);
    assertTrue(writer.prepareCommit().isEmpty());

    writer.write(MaxComputeStreamingUpsertManifests.manifest(1, 0, 2, List.of(oldB), serializer), null);
    var commits = List.copyOf(writer.prepareCommit());
    assertEquals(2, commits.size());
    assertEquals("old", commits.get(0).session);
    assertEquals(List.of("a", "b"), commits.get(0).streams);
    assertEquals(0, commits.get(0).epoch);
    assertEquals("later", commits.get(1).session);
    assertEquals(1, commits.get(1).epoch);
  }

  @Test
  void writerCanRejoinAfterRestoringItsFinishedMarker() throws Exception {
    var sink = sink();
    var manifestSink = new MaxComputeStreamingUpsertManifests(sink, 2);
    var writer = manifestSink.new Writer(0);
    var serializer = sink.getCommittableSerializer();
    writer.write(MaxComputeStreamingUpsertManifests.manifest(
        0, 0, Long.MAX_VALUE, List.of(), serializer), null);
    writer.write(MaxComputeStreamingUpsertManifests.manifest(1, 0, 5, List.of(), serializer), null);
    var restored = manifestSink.new Writer(5);
    restored.restore(writer.snapshotState(5).get(0), 5);

    restored.write(MaxComputeStreamingUpsertManifests.manifest(0, 5, 5, List.of(), serializer), null);
    var entry = new StagedPartition("", "restored", List.of("a"), List.of(2L));
    restored.write(MaxComputeStreamingUpsertManifests.manifest(0, 5, 7, List.of(entry), serializer), null);
    assertTrue(restored.prepareCommit().isEmpty());
    restored.write(MaxComputeStreamingUpsertManifests.manifest(1, 5, 7, List.of(), serializer), null);
    assertEquals("restored", restored.prepareCommit().iterator().next().session);
  }

  @Test
  void finalManifestAfterOneBarrierIsReplayedOnRestore() throws Exception {
    var sink = sink();
    var manifestSink = new MaxComputeStreamingUpsertManifests(sink, 2);
    var writer = manifestSink.new Writer(0);
    var serializer = sink.getCommittableSerializer();
    var stagedAfterBarrier = new StagedPartition("", "superseded", List.of("left"), List.of(1L));
    writer.write(MaxComputeStreamingUpsertManifests.manifest(0, 0, 5, List.of(), serializer), null);
    writer.write(MaxComputeStreamingUpsertManifests.manifest(
        0, 5, Long.MAX_VALUE, List.of(stagedAfterBarrier), serializer), null);
    writer.write(MaxComputeStreamingUpsertManifests.manifest(1, 0, 5, List.of(), serializer), null);
    assertTrue(writer.prepareCommit().isEmpty());

    var restored = manifestSink.new Writer(5);
    restored.restore(writer.snapshotState(5).get(0), 5);
    var replayedRight = new StagedPartition("", "replayed", List.of("right"), List.of(2L));
    restored.write(MaxComputeStreamingUpsertManifests.manifest(
        1, 5, Long.MAX_VALUE, List.of(replayedRight), serializer), null);
    assertTrue(restored.prepareCommit().isEmpty(), "The restored writer still needs to replay");

    var replayedLeft = new StagedPartition("", "replayed", List.of("left"), List.of(2L));
    restored.write(MaxComputeStreamingUpsertManifests.manifest(
        0, 5, Long.MAX_VALUE, List.of(replayedLeft), serializer), null);
    var ready = List.copyOf(restored.prepareCommit());
    assertEquals(1, ready.size());
    assertEquals("replayed", ready.get(0).session);
    assertEquals(List.of("left", "right"), ready.get(0).streams);

    writer.write(MaxComputeStreamingUpsertManifests.manifest(
        1, 5, Long.MAX_VALUE, List.of(), serializer), null);
    assertEquals("superseded", writer.prepareCommit().iterator().next().session);
  }

  @Test
  void aNewerManifestOnOneChannelDoesNotAdvanceAnOlderCheckpoint() throws Exception {
    var sink = sink();
    var manifestSink = new MaxComputeStreamingUpsertManifests(sink, 2);
    var writer = manifestSink.new Writer(0);
    var serializer = sink.getCommittableSerializer();
    var later = new StagedPartition("ds=a", "discard-on-restore", List.of("first"), List.of(1L));
    var earlier = new StagedPartition("ds=a", "retain-on-restore", List.of("second"), List.of(1L));
    writer.write(MaxComputeStreamingUpsertManifests.manifest(0, 0, 5, List.of(), serializer), null);
    writer.write(MaxComputeStreamingUpsertManifests.manifest(0, 5, 6, List.of(later), serializer), null);
    writer.write(MaxComputeStreamingUpsertManifests.manifest(1, 0, 5, List.of(earlier), serializer), null);

    var restored = manifestSink.new Writer(5);
    restored.restore(writer.snapshotState(5).get(0), 5);
    assertEquals("retain-on-restore", restored.prepareCommit().iterator().next().session);

    var replay = new StagedPartition("ds=a", "replayed", List.of("first"), List.of(2L));
    restored.write(MaxComputeStreamingUpsertManifests.manifest(0, 5, 7, List.of(replay), serializer), null);
    restored.write(MaxComputeStreamingUpsertManifests.manifest(1, 5, 7, List.of(), serializer), null);
    var ready = List.copyOf(restored.prepareCommit());
    assertEquals(1, ready.size());
    assertEquals("replayed", ready.get(0).session);
  }

  @Test
  void restoresMultiplePartitionManifestsInEpochOrder() throws Exception {
    var sink = sink();
    var manifestSink = new MaxComputeStreamingUpsertManifests(sink, 2);
    var writer = manifestSink.new Writer(0);
    var serializer = sink.getCommittableSerializer();
    var firstA = new StagedPartition("ds=a", "first-a", List.of("left"), List.of(1L));
    var firstB = new StagedPartition("ds=b", "first-b", List.of("left"), List.of(1L));
    var secondA = new StagedPartition("ds=a", "second-a", List.of("left"), List.of(2L));
    var anotherB = new StagedPartition("ds=b", "first-b", List.of("right"), List.of(1L));

    writer.write(MaxComputeStreamingUpsertManifests.manifest(
        0, 0, 1, List.of(firstB, firstA), serializer), null);
    writer.write(MaxComputeStreamingUpsertManifests.manifest(
        0, 1, 3, List.of(secondA), serializer), null);
    writer.write(MaxComputeStreamingUpsertManifests.manifest(
        1, 0, 3, List.of(anotherB), serializer), null);

    var restored = manifestSink.new Writer(3);
    restored.restore(writer.snapshotState(3).get(0), 3);
    var ready = List.copyOf(restored.prepareCommit());
    assertEquals(List.of("first-a", "first-b", "second-a"),
        ready.stream().map(entry -> entry.session).collect(java.util.stream.Collectors.toList()));
    assertEquals(List.of("left", "right"), ready.get(1).streams);
    assertEquals(1, ready.get(2).epoch);
  }

  private static MaxComputeTransactionalUpsertSink sink() {
    return new MaxComputeTransactionalUpsertSink(
        new OdpsConf("", "", "", "test"),
        new Configuration(),
        TableIdentifier.of("test", "table"),
        RowType.of(new BigIntType()),
        "",
        null,
        MaxComputeTransactionalUpsertSink.Sharing.STREAMING);
  }
}
