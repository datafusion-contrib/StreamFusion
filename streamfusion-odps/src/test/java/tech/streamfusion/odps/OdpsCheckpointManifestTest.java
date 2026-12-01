package tech.streamfusion.odps;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import tech.streamfusion.odps.OdpsTransactionalUpsertSink.StagedPartition;

class OdpsCheckpointManifestTest {
  @Test
  void waitsForWritersThatSkippedAnAbortedCheckpoint() throws Exception {
    var sink = sink();
    var manifestSink = new OdpsStreamingUpsertManifests(sink, 2);
    var writer = manifestSink.new Writer(0);
    var serializer = sink.getCommittableSerializer();
    var oldA = new StagedPartition("", "old", List.of("a"), List.of(1L));
    var oldB = new StagedPartition("", "old", List.of("b"), List.of(1L));
    var newer = new StagedPartition("", "later", List.of("a"), List.of(1L));

    writer.write(OdpsStreamingUpsertManifests.manifest(0, 0, 1, List.of(oldA), serializer), null);
    writer.write(OdpsStreamingUpsertManifests.manifest(0, 1, 2, List.of(newer), serializer), null);
    assertTrue(writer.prepareCommit().isEmpty());

    writer.write(OdpsStreamingUpsertManifests.manifest(1, 0, 2, List.of(oldB), serializer), null);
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
    var manifestSink = new OdpsStreamingUpsertManifests(sink, 2);
    var writer = manifestSink.new Writer(0);
    var serializer = sink.getCommittableSerializer();
    writer.write(OdpsStreamingUpsertManifests.manifest(
        0, 0, Long.MAX_VALUE, List.of(), serializer), null);
    writer.write(OdpsStreamingUpsertManifests.manifest(1, 0, 5, List.of(), serializer), null);
    var restored = manifestSink.new Writer(5);
    restored.restore(writer.snapshotState(5).get(0), 5);

    restored.write(OdpsStreamingUpsertManifests.manifest(0, 5, 5, List.of(), serializer), null);
    var entry = new StagedPartition("", "restored", List.of("a"), List.of(2L));
    restored.write(OdpsStreamingUpsertManifests.manifest(0, 5, 7, List.of(entry), serializer), null);
    assertTrue(restored.prepareCommit().isEmpty());
    restored.write(OdpsStreamingUpsertManifests.manifest(1, 5, 7, List.of(), serializer), null);
    assertEquals("restored", restored.prepareCommit().iterator().next().session);
  }

  private static OdpsTransactionalUpsertSink sink() {
    return new OdpsTransactionalUpsertSink(
        new OdpsConf("", "", "", "test"),
        new Configuration(),
        TableIdentifier.of("test", "table"),
        RowType.of(new BigIntType()),
        "",
        null,
        OdpsTransactionalUpsertSink.Sharing.STREAMING);
  }
}
